package queue

import "crypto/rand"

// The service serializes subscription changes and lane operations. Each peer
// has a bounded outbox serviced by its own event writer.
type subscriptionPeer struct {
	outbox     chan QueueEvent
	disconnect func()
	closed     bool
}

type subscription struct {
	id      string
	queueID string
	mode    SubscriptionMode
	mask    map[string]bool
	peer    *subscriptionPeer
}

type subscriptionBook struct {
	byID             map[string]subscription
	consumers        map[string]subscription
	sequence         map[string]uint64
	registrySequence uint64
}

func newSubscriptionBook() *subscriptionBook {
	return &subscriptionBook{
		byID: make(map[string]subscription), consumers: make(map[string]subscription), sequence: make(map[string]uint64),
	}
}

func (b *subscriptionBook) subscribe(lane *laneMemory, req SubscribeRequest, peer *subscriptionPeer) (SubscriptionSnapshot, error) {
	if req.SubscriberID == "" || (req.Mode != SubscriptionConsumer && req.Mode != SubscriptionObserver) || len(req.EventMask) == 0 {
		return SubscriptionSnapshot{}, queueError(CodeInvalidArgument, "missing subscriber identity, mode, or event mask")
	}
	discoverInput := req.QueueID == TaskInputQueueID && req.QueueGeneration == 0 && req.Mode == SubscriptionConsumer
	if !discoverInput && req.QueueGeneration != lane.layout.generation {
		return SubscriptionSnapshot{}, queueError(CodeQueueGenerationMismatch, "subscription Queue Generation differs")
	}
	if loadState(lane.data[laneStateOffset:]) != laneActive {
		return SubscriptionSnapshot{}, queueError(CodeQueueRetired, "queue is not ACTIVE")
	}
	mask := make(map[string]bool, len(req.EventMask))
	for _, event := range req.EventMask {
		switch event {
		case EventQueueStateChanged:
		case EventReadable, EventJournalWritable:
			if req.Mode != SubscriptionConsumer || (event == EventJournalWritable && req.QueueID != TaskInputQueueID) {
				return SubscriptionSnapshot{}, queueError(CodeInvalidArgument, "event requires the matching CONSUMER")
			}
		case EventWritable, EventSubscribed, EventUnsubscribed, EventQueueRetired:
			if req.Mode != SubscriptionObserver {
				return SubscriptionSnapshot{}, queueError(CodeInvalidArgument, "event requires an OBSERVER")
			}
		case EventRequestLedgerWritable:
		default:
			return SubscriptionSnapshot{}, queueError(CodeInvalidArgument, "invalid subscription event %q", event)
		}
		mask[event] = true
	}
	sub := subscription{id: rand.Text(), queueID: req.QueueID, mode: req.Mode, mask: mask, peer: peer}
	if req.Mode == SubscriptionConsumer {
		if current, ok := b.consumers[req.QueueID]; ok && !current.peer.closed {
			return SubscriptionSnapshot{}, queueError(CodeSubscriberExists, "queue already has a CONSUMER")
		}
		b.consumers[req.QueueID] = sub
	}
	b.byID[sub.id] = sub
	snapshot := queueSnapshot(lane)
	snapshot.SubscriptionID, snapshot.QueueID, snapshot.Mode = sub.id, sub.queueID, sub.mode
	snapshot.EventSequence = b.sequence[sub.queueID]
	if req.Mode == SubscriptionConsumer {
		if req.QueueID != TaskInputQueueID {
			b.publish(lane, req.QueueID, EventSubscribed)
		}
		if snapshot.ReadyCount > 0 {
			b.publish(lane, req.QueueID, EventReadable)
		}
	}
	return snapshot, nil
}

func queueSnapshot(lane *laneMemory) SubscriptionSnapshot {
	snapshot := SubscriptionSnapshot{
		QueueGeneration: lane.layout.generation, Capacity: lane.layout.capacity, QueueState: QueueStateActive,
	}
	switch loadState(lane.data[laneStateOffset:]) {
	case laneRetiring:
		snapshot.QueueState = QueueStateRetiring
	case laneRetired:
		snapshot.QueueState = QueueStateRetired
	}
	for index := uint32(0); index < lane.layout.capacity; index++ {
		slot, _ := lane.slot(index)
		switch loadState(slot) {
		case SlotFree:
			snapshot.AvailableSlots++
		case SlotReady:
			snapshot.ReadyCount++
		}
	}
	snapshot.AvailableBytes = uint64(snapshot.AvailableSlots) * uint64(lane.layout.payload)
	snapshot.Writable = snapshot.QueueState == QueueStateActive && snapshot.AvailableBytes > 0
	return snapshot
}

func (b *subscriptionBook) subscribeRegistry(req RegistrySubscribeRequest, peer *subscriptionPeer, queues []QueueDescriptor) (RegistrySnapshot, error) {
	if req.SubscriberID == "" || req.WatcherRole != "NODE_TASK_WATCHER" {
		return RegistrySnapshot{}, queueError(CodeInvalidArgument, "registry subscription requires the Node Task Watcher role")
	}
	sub := subscription{id: rand.Text(), peer: peer}
	b.byID[sub.id] = sub
	for i := range queues {
		if b.hasConsumer(queues[i].QueueID) {
			queues[i].SubscriptionState = SubscriptionStateSubscribed
		}
	}
	return RegistrySnapshot{SubscriptionID: sub.id, Queues: queues, EventSequence: b.registrySequence}, nil
}

func (b *subscriptionBook) remove(id, queueID string, peer *subscriptionPeer) bool {
	sub, ok := b.byID[id]
	if !ok || sub.queueID != queueID || sub.peer != peer {
		return false
	}
	delete(b.byID, id)
	if sub.mode != SubscriptionConsumer || b.consumers[queueID].id != id {
		return false
	}
	delete(b.consumers, queueID)
	return true
}

func (b *subscriptionBook) consumer(queueID, subscriptionID string, peer *subscriptionPeer) (subscription, error) {
	sub, ok := b.consumers[queueID]
	if !ok || sub.peer != peer || peer.closed || (subscriptionID != "" && sub.id != subscriptionID) {
		return subscription{}, queueError(CodeSubscriptionRequired, "a current CONSUMER subscription is required")
	}
	return sub, nil
}

func (b *subscriptionBook) hasConsumer(queueID string) bool {
	sub, ok := b.consumers[queueID]
	return ok && !sub.peer.closed
}

func (b *subscriptionBook) publish(lane *laneMemory, queueID, eventType string) {
	snapshot := queueSnapshot(lane)
	state := SubscriptionStateUnsubscribed
	if b.hasConsumer(queueID) {
		state = SubscriptionStateSubscribed
	}
	b.sequence[queueID]++
	event := QueueEvent{
		EventID: rand.Text(), EventType: eventType, EventSequence: b.sequence[queueID],
		QueueID: queueID, QueueGeneration: snapshot.QueueGeneration, SubscriptionState: state,
		ReadyCount: snapshot.ReadyCount, AvailableSlots: snapshot.AvailableSlots,
		AvailableBytes: snapshot.AvailableBytes, Writable: snapshot.Writable,
	}
	TraceReadable("published", event)
	for _, sub := range b.byID {
		if sub.queueID == queueID && sub.mask[eventType] {
			sub.peer.enqueue(event)
		}
	}
	if queueID != TaskInputQueueID {
		switch eventType {
		case EventSubscribed, EventUnsubscribed, EventQueueRetired, EventQueueStateChanged:
			b.publishRegistry(event)
		}
	}
}

func (b *subscriptionBook) publishRegistry(event QueueEvent) {
	b.registrySequence++
	event.EventID, event.EventSequence = rand.Text(), b.registrySequence
	for _, sub := range b.byID {
		if sub.queueID == "" {
			sub.peer.enqueue(event)
		}
	}
}

func (p *subscriptionPeer) enqueue(event QueueEvent) {
	if p.closed {
		return
	}
	select {
	case p.outbox <- event:
	default:
		p.closed = true
		p.disconnect()
	}
}

func (b *subscriptionBook) retire(desc QueueDescriptor) {
	b.sequence[desc.QueueID]++
	event := QueueEvent{
		QueueID: desc.QueueID, QueueGeneration: desc.QueueGeneration, EventID: rand.Text(),
		EventType: EventQueueRetired, EventSequence: b.sequence[desc.QueueID],
		SubscriptionState: SubscriptionStateUnsubscribed,
	}
	for id, sub := range b.byID {
		if sub.queueID == desc.QueueID {
			if sub.mask[EventQueueRetired] || sub.mask[EventQueueStateChanged] {
				sub.peer.enqueue(event)
			}
			delete(b.byID, id)
		}
	}
	delete(b.consumers, desc.QueueID)
	b.publishRegistry(event)
}

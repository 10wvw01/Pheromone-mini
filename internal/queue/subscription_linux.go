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

// newSubscriptionBook 构造订阅索引和事件登记簿。
// 返回：指向 subscriptionBook 的引用。
func newSubscriptionBook() *subscriptionBook {
	return &subscriptionBook{
		byID: make(map[string]subscription), consumers: make(map[string]subscription), sequence: make(map[string]uint64),
	}
}

// subscribe 登记 lane 订阅并取得当前状态。
// 参数：lane 为正在访问的共享内存队列；req 为本次调用的请求；peer 为请求所属的客户端会话。
// 返回：SubscriptionSnapshot 值；操作失败原因，成功时为 nil。
func (b *subscriptionBook) subscribe(lane *laneMemory, req SubscribeRequest, peer *subscriptionPeer) (SubscriptionSnapshot, error) {
	if req.SubscriberID == "" || (req.Mode != SubscriptionConsumer && req.Mode != SubscriptionObserver) || len(req.EventMask) == 0 {
		return SubscriptionSnapshot{}, queueError(CodeInvalidArgument, "missing subscriber identity, mode, or event mask")
	}
	// 只允许输入队列消费者用零代际发现当前实例；其余订阅必须匹配明确的代际。
	discoverInput := req.QueueID == TaskInputQueueID && req.QueueGeneration == 0 && req.Mode == SubscriptionConsumer
	if !discoverInput && req.QueueGeneration != lane.layout.generation {
		return SubscriptionSnapshot{}, queueError(CodeQueueGenerationMismatch, "subscription Queue Generation differs")
	}
	if loadState(lane.data[laneStateOffset:]) != laneActive {
		return SubscriptionSnapshot{}, queueError(CodeQueueRetired, "queue is not ACTIVE")
	}
	// 校验该订阅角色允许接收的事件，再将掩码转为查找表。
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
	// 返回初始快照和事件序号，客户端据此接续后续事件。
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

// queueSnapshot 构造 lane 状态快照。
// 参数：lane 为正在访问的共享内存队列。
// 返回：SubscriptionSnapshot 值。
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

// subscribeRegistry 登记注册表订阅并生成初始快照。
// 参数：req 为本次调用的请求；peer 为请求所属的客户端会话；queues 为一组 QueueDescriptor。
// 返回：RegistrySnapshot 值；操作失败原因，成功时为 nil。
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

// remove 移除指定订阅。
// 参数：id 为当前记录或对象的标识；queueID 为队列的逻辑标识；peer 为请求所属的客户端会话。
// 返回：是否成功、命中或满足该函数所述条件。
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

// consumer 查找 lane 当前消费者。
// 参数：queueID 为队列的逻辑标识；subscriptionID 为订阅建立时分配的唯一标识；peer 为请求所属的客户端会话。
// 返回：subscription 值；操作失败原因，成功时为 nil。
func (b *subscriptionBook) consumer(queueID, subscriptionID string, peer *subscriptionPeer) (subscription, error) {
	sub, ok := b.consumers[queueID]
	if !ok || sub.peer != peer || peer.closed || (subscriptionID != "" && sub.id != subscriptionID) {
		return subscription{}, queueError(CodeSubscriptionRequired, "a current CONSUMER subscription is required")
	}
	return sub, nil
}

// hasConsumer 检查 lane 是否已有消费者。
// 参数：queueID 为队列的逻辑标识。
// 返回：当前 lane 已存在消费订阅时为 true。
func (b *subscriptionBook) hasConsumer(queueID string) bool {
	sub, ok := b.consumers[queueID]
	return ok && !sub.peer.closed
}

// publish 向 lane 订阅者发布事件。
// 参数：lane 为正在访问的共享内存队列；queueID 为队列的逻辑标识；eventType 为待发送或校验的事件类型。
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

// publishRegistry 向注册表订阅者发布变更。
// 参数：event 为待处理的事件。
func (b *subscriptionBook) publishRegistry(event QueueEvent) {
	b.registrySequence++
	event.EventID, event.EventSequence = rand.Text(), b.registrySequence
	for _, sub := range b.byID {
		if sub.queueID == "" {
			sub.peer.enqueue(event)
		}
	}
}

// enqueue 将待送事件加入订阅队列。
// 参数：event 为待处理的事件。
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

// retire 清理退役 lane 的订阅状态。
// 参数：desc 为QueueDescriptor 值。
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

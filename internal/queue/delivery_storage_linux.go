package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"triggerEngine/internal/perftrace"
	"unicode/utf8"
	"unsafe"
)

const (
	slotSequenceOffset  = 8
	leaseDeadlineOffset = 16
	leaseVersionOffset  = 24
	leaseOwnerStart     = 32
	leaseOwnerEnd       = 48
	slotReasonStart     = slotTaskIDEnd
	slotReasonEnd       = slotHeaderSize
)

func leaseDeadline(now, durationMS uint64) (uint64, error) {
	const nsPerMS = 1_000_000
	if durationMS == 0 || durationMS > (math.MaxUint64-now)/nsPerMS {
		return 0, queueError(CodeInvalidArgument, "lease duration is out of range")
	}
	return now + durationMS*nsPerMS, nil
}

// Lease allocation publishes the attempt and state together. If Queue exits
// before this store, the next Receive still sees the prior committed attempt.
func publishLease(row []byte, attempt uint32) {
	var word [8]byte
	binary.LittleEndian.PutUint32(word[:4], SlotLeased)
	binary.LittleEndian.PutUint32(word[4:], attempt)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&row[0])), binary.NativeEndian.Uint64(word[:]))
}

func slotAttempt(row []byte) uint32 {
	return binary.LittleEndian.Uint32(row[4:8])
}

func leaseOwner(subscriptionID string) [16]byte {
	sum := sha256.Sum256([]byte(subscriptionID))
	return [16]byte(sum[:16])
}

func setLeaseDeadline(row []byte, deadline uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], deadline)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&row[leaseDeadlineOffset])), binary.NativeEndian.Uint64(encoded[:]))
}

// receive selects the oldest READY slot. The Queue service verifies ownership
// of the CONSUMER subscription and holds the storage lock while calling it.
func (l *laneMemory) receive(queueID, subscriptionID string, now, durationMS, maxInflight uint64) (Delivery, error) {
	return l.receiveCommitted(queueID, subscriptionID, now, durationMS, maxInflight, l.commitDirect)
}

func (l *laneMemory) receiveCommitted(queueID, subscriptionID string, now, durationMS, maxInflight uint64, commit laneCommit) (Delivery, error) {
	deadline, err := leaseDeadline(now, durationMS)
	if err != nil {
		return Delivery{}, err
	}
	if loadState(l.data[laneStateOffset:]) != laneActive {
		return Delivery{}, queueError(CodeQueueRetired, "queue is not ACTIVE")
	}
	var candidate []byte
	var candidateIndex uint32
	var candidateSequence uint64
	var inflight uint64
	for index := uint32(0); index < l.layout.capacity; index++ {
		row, _ := l.slot(index)
		expireLease(row, now)
		if loadState(row) == SlotLeased {
			inflight++
			continue
		}
		if loadState(row) != SlotReady {
			continue
		}
		sequence := binary.LittleEndian.Uint64(row[slotSequenceOffset:])
		if candidate == nil || sequence < candidateSequence {
			candidate, candidateIndex, candidateSequence = row, index, sequence
		}
	}
	if inflight >= maxInflight {
		return Delivery{}, queueError(CodeInflightLimitReached, "consumer has no free delivery leases")
	}
	if candidate == nil {
		return Delivery{}, queueError(CodeQueueEmpty, "queue contains no READY task")
	}
	taskID, payload, err := checkSlotPayload(candidate)
	if err != nil {
		return Delivery{}, err
	}
	var task ForwardTask
	if err := json.Unmarshal(payload, &task); err != nil || task.TaskID != taskID {
		return Delivery{}, queueError(CodeQueueRecoveryFailed, "invalid persisted task payload")
	}
	attempt := slotAttempt(candidate)
	if attempt == math.MaxUint32 {
		return Delivery{}, queueError(CodeQueueRecoveryFailed, "delivery attempt exhausted")
	}
	attempt++
	result := Delivery{
		Task: task, QueueID: queueID, QueueGeneration: l.layout.generation,
		DeliveryID: formatDeliveryID(l.layout.generation, candidateIndex, candidateSequence, attempt),
		Attempt:    attempt, LeaseDurationMS: durationMS,
	}
	decision := laneDecision{
		Operation: decisionReceive, QueueID: queueID, Generation: l.layout.generation,
		Index: candidateIndex, SlotSequence: candidateSequence, Attempt: attempt,
		Deadline: deadline, LeaseVersion: 1, Owner: leaseOwner(subscriptionID),
	}
	if err := commit(decision, result); err != nil {
		return Delivery{}, err
	}
	return result, nil
}

// deliverySlot resolves the ID before any state transition. Slot reuse and
// redelivery invalidate the previous ID even within the same generation.
func (l *laneMemory) deliverySlot(id string) ([]byte, error) {
	row, _, err := l.lookupDelivery(id)
	return row, err
}

func (l *laneMemory) lookupDelivery(id string) ([]byte, uint32, error) {
	row, index, err := l.lookupDeliveryRecord(id)
	if err != nil {
		return nil, 0, err
	}
	if loadState(row) == SlotFree {
		return nil, 0, queueError(CodeDeliveryNotFound, "DeliveryID has been reclaimed")
	}
	return row, index, nil
}

func (l *laneMemory) lookupDeliveryRecord(id string) ([]byte, uint32, error) {
	parts := strings.SplitN(id, ":", 5)
	if len(parts) != 4 {
		return nil, 0, queueError(CodeDeliveryNotFound, "malformed DeliveryID")
	}
	var fields [4]uint64
	for index, field := range parts {
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil || strconv.FormatUint(value, 10) != field {
			return nil, 0, queueError(CodeDeliveryNotFound, "malformed DeliveryID")
		}
		fields[index] = value
	}
	generation, index, sequence, attempt := fields[0], fields[1], fields[2], fields[3]
	if generation != l.layout.generation || index >= uint64(l.layout.capacity) || sequence == 0 || attempt == 0 {
		return nil, 0, queueError(CodeDeliveryNotFound, "DeliveryID does not identify this queue generation")
	}
	row, _ := l.slot(uint32(index))
	if state := loadState(row); state == SlotWriting ||
		binary.LittleEndian.Uint64(row[slotSequenceOffset:]) != sequence || uint64(slotAttempt(row)) != attempt {
		return nil, 0, queueError(CodeDeliveryNotFound, "DeliveryID is no longer current")
	}
	return row, uint32(index), nil
}

func (l *laneMemory) renewLease(deliveryID, subscriptionID string, now, durationMS uint64) (LeaseInfo, error) {
	return l.renewLeaseCommitted("", deliveryID, subscriptionID, now, durationMS, l.commitDirect)
}

func (l *laneMemory) renewLeaseCommitted(queueID, deliveryID, subscriptionID string, now, durationMS uint64, commit laneCommit) (LeaseInfo, error) {
	if loadState(l.data[laneStateOffset:]) != laneActive {
		return LeaseInfo{}, queueError(CodeQueueRetired, "queue is not ACTIVE")
	}
	row, index, err := l.lookupDelivery(deliveryID)
	if err != nil {
		return LeaseInfo{}, err
	}
	if err := checkLease(row, subscriptionID, now); err != nil {
		return LeaseInfo{}, err
	}
	deadline, err := leaseDeadline(now, durationMS)
	if err != nil {
		return LeaseInfo{}, err
	}
	version := binary.LittleEndian.Uint64(row[leaseVersionOffset:])
	if version == math.MaxUint64 {
		return LeaseInfo{}, queueError(CodeQueueRecoveryFailed, "lease version exhausted")
	}
	version++
	result := LeaseInfo{DeliveryID: deliveryID, LeaseDurationMS: durationMS, LeaseVersion: version}
	decision := laneDecision{
		Operation: decisionRenew, QueueID: queueID, Generation: l.layout.generation,
		Index: index, SlotSequence: binary.LittleEndian.Uint64(row[slotSequenceOffset:]),
		Attempt: slotAttempt(row), Deadline: deadline, LeaseVersion: version,
	}
	if err := commit(decision, result); err != nil {
		return LeaseInfo{}, err
	}
	return result, nil
}

func expireLease(row []byte, now uint64) bool {
	if loadState(row) != SlotLeased || readLeaseDeadline(row) > now {
		return false
	}
	storeState(row, SlotReady)
	return true
}

func checkLease(row []byte, subscriptionID string, now uint64) error {
	state := loadState(row)
	if state == SlotReady || (state == SlotLeased && readLeaseDeadline(row) <= now) {
		return queueError(CodeLeaseExpired, "delivery lease has expired")
	}
	if state != SlotLeased {
		return queueError(CodeDeliveryStateConflict, "delivery has already been settled")
	}
	if [16]byte(row[leaseOwnerStart:leaseOwnerEnd]) != leaseOwner(subscriptionID) {
		return queueError(CodeSubscriptionRequired, "consumer does not own the delivery lease")
	}
	return nil
}

// settle publishes a terminal slot. Reclamation waits for the Request Ledger
// and any Transfer Journal references to become safe.
func (l *laneMemory) settle(queueID, deliveryID, subscriptionID string, now uint64, reasonCode string) (SettlementResult, error) {
	return l.settleCommitted(queueID, deliveryID, subscriptionID, now, reasonCode, l.commitDirect)
}

func (l *laneMemory) settleCommitted(queueID, deliveryID, subscriptionID string, now uint64, reasonCode string, commit laneCommit) (SettlementResult, error) {
	target, finalState := SlotAcked, "ACKED"
	if reasonCode != "" {
		if !utf8.ValidString(reasonCode) || strings.ContainsRune(reasonCode, 0) || len(reasonCode) > slotReasonEnd-slotReasonStart {
			return SettlementResult{}, queueError(CodeInvalidArgument, "invalid terminal reason code")
		}
		target, finalState = SlotRejected, "REJECTED"
	} else if l.layout.kind == QueueTypeTaskInput {
		return SettlementResult{}, queueError(CodeTransferRequired, "Task Input ACK requires Transfer")
	}
	row, index, err := l.lookupDeliveryRecord(deliveryID)
	if err != nil {
		return SettlementResult{}, err
	}
	result := SettlementResult{
		QueueID: queueID, QueueGeneration: l.layout.generation, DeliveryID: deliveryID, FinalState: finalState,
	}
	state := loadState(row)
	if state == SlotFree {
		state = binary.LittleEndian.Uint32(row[60:64])
	}
	if state == target {
		result.Duplicate = true
		return result, nil
	}
	if state == SlotAcked || state == SlotRejected {
		return SettlementResult{}, queueError(CodeDeliveryStateConflict, "delivery has already been settled")
	}
	if err := checkLease(row, subscriptionID, now); err != nil {
		return SettlementResult{}, err
	}
	if loadState(l.data[laneStateOffset:]) != laneActive {
		return SettlementResult{}, queueError(CodeQueueRetired, "queue is not ACTIVE")
	}
	decision := laneDecision{
		Operation: decisionSettle, QueueID: queueID, Generation: l.layout.generation,
		Index: index, SlotSequence: binary.LittleEndian.Uint64(row[slotSequenceOffset:]),
		Attempt: slotAttempt(row), Terminal: target, ReasonCode: reasonCode,
	}
	if err := commit(decision, result); err != nil {
		return SettlementResult{}, err
	}
	return result, nil
}

func commitSettlement(row []byte, target uint32, reason string) {
	field := row[slotReasonStart:slotReasonEnd]
	clear(field)
	copy(field, reason)
	storeState(row, target)
}

func (l *laneMemory) commitDirect(decision laneDecision, _ any) error {
	return l.applyDecision(decision, perftrace.Record{})
}

func formatDeliveryID(generation uint64, index uint32, sequence uint64, attempt uint32) string {
	return fmt.Sprintf("%d:%d:%d:%d", generation, index, sequence, attempt)
}

func readLeaseDeadline(row []byte) uint64 {
	return binary.LittleEndian.Uint64(row[leaseDeadlineOffset:])
}

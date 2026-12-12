package queue

import (
	"crypto/sha256"
	"encoding/binary"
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

// leaseDeadline 计算当前投递的租约截止时间。
// 参数：now 为用于计算时效的当前时间；durationMS 为请求的租约或等待时长，单位为毫秒。
// 返回：租约截止的绝对单调时钟纳秒值；零时长或计算溢出时返回错误。
func leaseDeadline(now, durationMS uint64) (uint64, error) {
	const nsPerMS = 1_000_000
	if durationMS == 0 || durationMS > (math.MaxUint64-now)/nsPerMS {
		return 0, queueError(CodeInvalidArgument, "lease duration is out of range")
	}
	return now + durationMS*nsPerMS, nil
}

// Lease allocation publishes the attempt and state together. If Queue exits
// before this store, the next Receive still sees the prior committed attempt.
// publishLease 向槽位发布租约信息。
// 参数：row 为当前持久记录的字节视图；attempt 为该槽位的投递尝试号。
func publishLease(row []byte, attempt uint32) {
	var word [8]byte
	binary.LittleEndian.PutUint32(word[:4], SlotLeased)
	binary.LittleEndian.PutUint32(word[4:], attempt)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&row[0])), binary.NativeEndian.Uint64(word[:]))
}

// slotAttempt 读取槽位的投递尝试次数。
// 参数：row 为当前持久记录的字节视图。
// 返回：当前槽位的投递尝试次数。
func slotAttempt(row []byte) uint32 {
	return binary.LittleEndian.Uint32(row[4:8])
}

// leaseOwner 将订阅标识哈希为槽位可保存的租约持有者标识。
// 参数：subscriptionID 为订阅建立时分配的唯一标识。
// 返回：订阅标识 SHA-256 摘要的前 16 字节。
func leaseOwner(subscriptionID string) [16]byte {
	sum := sha256.Sum256([]byte(subscriptionID))
	return [16]byte(sum[:16])
}

// setLeaseDeadline 更新槽位的租约截止时间。
// 参数：row 为当前持久记录的字节视图；deadline 为操作或租约的截止时刻。
func setLeaseDeadline(row []byte, deadline uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], deadline)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&row[leaseDeadlineOffset])), binary.NativeEndian.Uint64(encoded[:]))
}

// receive selects the oldest READY slot. The Queue service verifies ownership
// of the CONSUMER subscription and holds the storage lock while calling it.
// receive 从队列取得下一条投递。
// 参数：queueID 为队列的逻辑标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；durationMS 为请求的租约或等待时长，单位为毫秒；maxInflight 为允许该消费者同时持有的未结算投递数。
// 返回：投递内容及租约信息；操作失败原因，成功时为 nil。
func (l *laneMemory) receive(queueID, subscriptionID string, now, durationMS, maxInflight uint64) (Delivery, error) {
	return l.receiveCommitted(queueID, subscriptionID, now, durationMS, maxInflight, l.commitDirect)
}

// receiveCommitted 领取投递并执行对应的提交回调。
// 参数：queueID 为队列的逻辑标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；durationMS 为请求的租约或等待时长，单位为毫秒；maxInflight 为允许该消费者同时持有的未结算投递数；commit 为laneCommit 值。
// 返回：投递内容及租约信息；操作失败原因，成功时为 nil。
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
	// 确认并发租约额度后才领取最早的可读槽位。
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
	task, err := l.decodeTask(payload)
	if err != nil || task.TaskID != taskID {
		return Delivery{}, queueError(CodeQueueRecoveryFailed, "invalid persisted task payload")
	}
	// 每次发布新租约都推进尝试号，旧投递标识随之失效。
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
// deliverySlot 按投递标识查找对应槽位。
// 参数：id 为当前记录或对象的标识。
// 返回：投递对应槽位的共享内存视图及标识校验错误。
func (l *laneMemory) deliverySlot(id string) ([]byte, error) {
	row, _, err := l.lookupDelivery(id)
	return row, err
}

// lookupDelivery 校验并定位当前有效投递。
// 参数：id 为当前记录或对象的标识。
// 返回：未回收槽位的字节视图、槽位索引及查找错误。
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

// lookupDeliveryRecord 定位投递及其持久记录。
// 参数：id 为当前记录或对象的标识。
// 返回：与投递标识匹配的持久槽位视图、槽位索引及标识校验错误。
func (l *laneMemory) lookupDeliveryRecord(id string) ([]byte, uint32, error) {
	// 依次解析代际、槽位索引、序号和尝试号，防止旧标识误操作复用后的槽位。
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

// renewLease 延长当前投递的租约。
// 参数：deliveryID 为包含队列代际、槽位序号和尝试号的投递标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；durationMS 为请求的租约或等待时长，单位为毫秒。
// 返回：更新后的租约信息（含标识、时长和版本）及错误。
func (l *laneMemory) renewLease(deliveryID, subscriptionID string, now, durationMS uint64) (LeaseInfo, error) {
	return l.renewLeaseCommitted("", deliveryID, subscriptionID, now, durationMS, l.commitDirect)
}

// renewLeaseCommitted 持久提交一次续租。
// 参数：queueID 为队列的逻辑标识；deliveryID 为包含队列代际、槽位序号和尝试号的投递标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；durationMS 为请求的租约或等待时长，单位为毫秒；commit 为laneCommit 值。
// 返回：更新后的租约信息及校验或提交错误。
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

// expireLease 回收过期租约并推进槽位状态。
// 参数：row 为当前持久记录的字节视图；now 为用于计算时效的当前时间。
// 返回：是否成功、命中或满足该函数所述条件。
func expireLease(row []byte, now uint64) bool {
	if loadState(row) != SlotLeased || readLeaseDeadline(row) > now {
		return false
	}
	storeState(row, SlotReady)
	return true
}

// checkLease 检查当前投递的租约是否仍有效。
// 参数：row 为当前持久记录的字节视图；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间。
// 返回：操作失败原因，成功时为 nil。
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
// settle 按消费结果结算投递。
// 参数：queueID 为队列的逻辑标识；deliveryID 为包含队列代际、槽位序号和尝试号的投递标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；reasonCode 为结算或状态变更使用的原因码。
// 返回：投递的最终状态和结算原因，以及结算错误。
func (l *laneMemory) settle(queueID, deliveryID, subscriptionID string, now uint64, reasonCode string) (SettlementResult, error) {
	return l.settleCommitted(queueID, deliveryID, subscriptionID, now, reasonCode, l.commitDirect)
}

// settleCommitted 持久提交投递结算。
// 参数：queueID 为队列的逻辑标识；deliveryID 为包含队列代际、槽位序号和尝试号的投递标识；subscriptionID 为订阅建立时分配的唯一标识；now 为用于计算时效的当前时间；reasonCode 为结算或状态变更使用的原因码；commit 为laneCommit 值。
// 返回：投递的最终状态和结算原因，以及校验或持久提交错误。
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
	// 相同目标状态表示完成过相同结算，可直接返回持久结果。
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

// commitSettlement 将结算决策应用到槽位。
// 参数：row 为当前持久记录的字节视图；target 为本次操作的目标；reason 为记录操作原因的说明。
func commitSettlement(row []byte, target uint32, reason string) {
	field := row[slotReasonStart:slotReasonEnd]
	clear(field)
	copy(field, reason)
	storeState(row, target)
}

// commitDirect 在无需槽位决策时直接提交结果。
// 参数：decision 为用于发布或重放槽位变更的持久决策；_ 为与当前请求类型对应的值。
// 返回：操作失败原因，成功时为 nil。
func (l *laneMemory) commitDirect(decision laneDecision, _ any) error {
	return l.applyDecision(decision, perftrace.Record{})
}

// formatDeliveryID 用标识组成部分编码投递标识。
// 参数：generation 为用于区分队列实例复用的代际；index 为条目索引；sequence 为当前槽位或报告的序号；attempt 为该槽位的投递尝试号。
// 返回：由代际、槽位索引、槽位序号和尝试号组成的投递标识。
func formatDeliveryID(generation uint64, index uint32, sequence uint64, attempt uint32) string {
	return fmt.Sprintf("%d:%d:%d:%d", generation, index, sequence, attempt)
}

// readLeaseDeadline 读取槽位持久记录中的租约截止时间。
// 参数：row 为当前持久记录的字节视图。
// 返回：持久记录里的绝对租约截止时间。
func readLeaseDeadline(row []byte) uint64 {
	return binary.LittleEndian.Uint64(row[leaseDeadlineOffset:])
}

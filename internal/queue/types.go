package queue

import (
	"fmt"

	"triggerEngine/internal/contract"
)

const (
	TaskInputQueueID = "pq://v1/task-input"

	QueueStateActive   = "ACTIVE"
	QueueStateRetiring = "RETIRING"
	QueueStateRetired  = "RETIRED"

	SubscriptionStateSubscribed   = "SUBSCRIBED"
	SubscriptionStateUnsubscribed = "UNSUBSCRIBED"

	SlotFree     uint32 = 0
	SlotWriting  uint32 = 1
	SlotReady    uint32 = 2
	SlotLeased   uint32 = 3
	SlotAcked    uint32 = 4
	SlotRejected uint32 = 5

	QueueTypeTaskInput  uint32 = 1
	QueueTypeTaskOutput uint32 = 2
)

type ForwardTask = contract.ForwardTask

type QueueDescriptor struct {
	QueueID           string `json:"queue_id"`
	OwnerProcessID    string `json:"owner_process_id"`
	PID               int    `json:"pid"`
	StartTicks        uint64 `json:"start_ticks"`
	NodeBootID        string `json:"node_boot_id"`
	ConfigDigest      string `json:"config_digest"`
	QueueGeneration   uint64 `json:"queue_generation"`
	Capacity          uint32 `json:"capacity"`
	QueueState        string `json:"queue_state"`
	SubscriptionState string `json:"subscription_state"`
}

type Delivery struct {
	Task            ForwardTask `json:"task"`
	QueueID         string      `json:"queue_id"`
	QueueGeneration uint64      `json:"queue_generation"`
	DeliveryID      string      `json:"delivery_id"`
	Attempt         uint32      `json:"attempt"`
	LeaseDurationMS uint64      `json:"lease_duration_ms"`
}

type CreateTaskOutputRequest struct {
	ProcessID    string `json:"process_id"`
	PID          int    `json:"pid"`
	StartTicks   uint64 `json:"start_ticks"`
	NodeBootID   string `json:"node_boot_id"`
	ConfigDigest string `json:"config_digest"`
}

type RetireTaskOutputRequest struct {
	ProcessID       string `json:"process_id"`
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	ReasonCode      string `json:"reason_code"`
}

type WriteRequest struct {
	QueueID         string      `json:"queue_id"`
	QueueGeneration uint64      `json:"queue_generation"`
	Task            ForwardTask `json:"task"`
}

type WriteResult struct {
	Accepted        bool   `json:"accepted"`
	Duplicate       bool   `json:"duplicate"`
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	TaskID          string `json:"task_id"`
}

type ReceiveRequest struct {
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	SubscriptionID  string `json:"subscription_id"`
}

type RenewLeaseRequest struct {
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	DeliveryID      string `json:"delivery_id"`
}

type LeaseInfo struct {
	DeliveryID      string `json:"delivery_id"`
	LeaseDurationMS uint64 `json:"lease_duration_ms"`
	LeaseVersion    uint64 `json:"lease_version"`
}

type AckRequest struct {
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	DeliveryID      string `json:"delivery_id"`
}

type RejectRequest struct {
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	DeliveryID      string `json:"delivery_id"`
	ReasonCode      string `json:"reason_code"`
	ReasonMessage   string `json:"reason_message"`
}

type SettlementResult struct {
	QueueID         string `json:"queue_id"`
	QueueGeneration uint64 `json:"queue_generation"`
	DeliveryID      string `json:"delivery_id"`
	FinalState      string `json:"final_state"`
	Duplicate       bool   `json:"duplicate"`
}

type TransferRequest struct {
	SourceQueueID         string `json:"source_queue_id"`
	SourceQueueGeneration uint64 `json:"source_queue_generation"`
	SourceDeliveryID      string `json:"source_delivery_id"`
	TargetQueueID         string `json:"target_queue_id"`
	TargetQueueGeneration uint64 `json:"target_queue_generation"`
	TargetProcessID       string `json:"target_process_id"`
}

type TransferStatus string

const (
	TransferInProgress TransferStatus = "IN_PROGRESS"
	TransferCommitted  TransferStatus = "COMMITTED"
	TransferAborted    TransferStatus = "ABORTED"
)

type TransferResult struct {
	TransferID            string         `json:"transfer_id"`
	TaskID                string         `json:"task_id"`
	SourceQueueID         string         `json:"source_queue_id"`
	SourceDeliveryID      string         `json:"source_delivery_id"`
	TargetQueueID         string         `json:"target_queue_id"`
	TargetQueueGeneration uint64         `json:"target_queue_generation"`
	Status                TransferStatus `json:"status"`
}

type SubscriptionMode string

const (
	SubscriptionConsumer SubscriptionMode = "CONSUMER"
	SubscriptionObserver SubscriptionMode = "OBSERVER"
)

type SubscribeRequest struct {
	QueueID         string           `json:"queue_id"`
	QueueGeneration uint64           `json:"queue_generation"`
	SubscriberID    string           `json:"subscriber_id"`
	Mode            SubscriptionMode `json:"mode"`
	EventMask       []string         `json:"event_mask"`
}

type SubscriptionSnapshot struct {
	SubscriptionID  string           `json:"subscription_id"`
	QueueID         string           `json:"queue_id"`
	QueueGeneration uint64           `json:"queue_generation"`
	Mode            SubscriptionMode `json:"mode"`
	QueueState      string           `json:"queue_state"`
	Capacity        uint32           `json:"capacity"`
	ReadyCount      uint32           `json:"ready_count"`
	AvailableSlots  uint32           `json:"available_slots"`
	AvailableBytes  uint64           `json:"available_bytes"`
	Writable        bool             `json:"writable"`
	EventSequence   uint64           `json:"event_sequence"`
}

type UnsubscribeRequest struct {
	QueueID        string `json:"queue_id"`
	SubscriptionID string `json:"subscription_id"`
}

type RegistrySubscribeRequest struct {
	SubscriberID string `json:"subscriber_id"`
	WatcherRole  string `json:"watcher_role"`
}

type RegistryUnsubscribeRequest struct {
	SubscriptionID string `json:"subscription_id"`
}

type RegistrySnapshot struct {
	SubscriptionID string            `json:"subscription_id"`
	Queues         []QueueDescriptor `json:"queues"`
	EventSequence  uint64            `json:"event_sequence"`
}

type QueueEvent struct {
	EventID           string `json:"event_id"`
	EventSequence     uint64 `json:"event_sequence"`
	EventType         string `json:"event_type"`
	QueueID           string `json:"queue_id"`
	QueueGeneration   uint64 `json:"queue_generation"`
	ReadyCount        uint32 `json:"ready_count"`
	AvailableSlots    uint32 `json:"available_slots"`
	AvailableBytes    uint64 `json:"available_bytes"`
	Writable          bool   `json:"writable"`
	SubscriptionState string `json:"subscription_state"`
}

const (
	EventReadable              = "READABLE"
	EventWritable              = "WRITABLE"
	EventSubscribed            = "SUBSCRIBED"
	EventUnsubscribed          = "UNSUBSCRIBED"
	EventQueueRetired          = "QUEUE_RETIRED"
	EventQueueStateChanged     = "QUEUE_STATE_CHANGED"
	EventJournalWritable       = "JOURNAL_WRITABLE"
	EventRequestLedgerWritable = "REQUEST_LEDGER_WRITABLE"
)

const (
	CodeQueueEmpty                 = "QUEUE_EMPTY"
	CodeQueueFull                  = "QUEUE_FULL"
	CodeInflightLimitReached       = "INFLIGHT_LIMIT_REACHED"
	CodeLeaseExpired               = "LEASE_EXPIRED"
	CodeDeliveryNotFound           = "DELIVERY_NOT_FOUND"
	CodeDeliveryStateConflict      = "DELIVERY_STATE_CONFLICT"
	CodeTransferRequired           = "TRANSFER_REQUIRED"
	CodeTransferConflict           = "TRANSFER_CONFLICT"
	CodeTransferExpired            = "TRANSFER_EXPIRED"
	CodeTransferIDConflict         = "TRANSFER_ID_CONFLICT"
	CodeTransferJournalFull        = "TRANSFER_JOURNAL_FULL"
	CodeRequestLedgerFull          = "REQUEST_LEDGER_FULL"
	CodeRequestExpired             = "REQUEST_EXPIRED"
	CodeRequestSequenceOutOfRange  = "REQUEST_SEQUENCE_OUT_OF_RANGE"
	CodeRequestIDConflict          = "REQUEST_ID_CONFLICT"
	CodeSubscriptionRequired       = "SUBSCRIPTION_REQUIRED"
	CodeSubscriberExists           = "SUBSCRIBER_EXISTS"
	CodeQueueNotFound              = "QUEUE_NOT_FOUND"
	CodeQueueGenerationMismatch    = "QUEUE_GENERATION_MISMATCH"
	CodeQueueRetired               = "QUEUE_RETIRED"
	CodeQueueUnsubscribed          = "QUEUE_UNSUBSCRIBED"
	CodeProcessIDConflict          = "PROCESS_ID_CONFLICT"
	CodeTaskIDConflict             = "TASK_ID_CONFLICT"
	CodeQueueRecoveryFailed        = "QUEUE_RECOVERY_FAILED"
	CodeQueueProcessUnavailable    = "QUEUE_PROCESS_UNAVAILABLE"
	CodeMessageTooLarge            = "MESSAGE_TOO_LARGE"
	CodeProtocolVersionUnsupported = "PROTOCOL_VERSION_UNSUPPORTED"
	CodePermissionDenied           = "PERMISSION_DENIED"
	CodeInvalidArgument            = "INVALID_ARGUMENT"
	CodeInternalError              = "INTERNAL_ERROR"
)

type Error struct {
	Code      string
	Message   string
	RequestID string
}

// Error 生成 Queue 错误文本。
// 返回：用于日志或调用方诊断的错误文本。
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// queueError 构造带状态码的 Queue 错误。
// 参数：code 为机器可读的错误状态码；format 为该操作生成或使用的文本；args 为按调用顺序提供的一组 any。
// 返回：操作失败原因，成功时为 nil。
func queueError(code, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

type QueueEventStream interface {
	Events() <-chan QueueEvent
	Close() error
}

// ApplyEvent reconciles a subscription against a newer queue state hint. Each
// event carries the current counts so a later event also covers a sequence gap.
// ApplyEvent 将注册表事件合并到本地快照。
// 参数：event 为待处理的事件。
// 返回：是否成功、命中或满足该函数所述条件。
func (s *SubscriptionSnapshot) ApplyEvent(event QueueEvent) bool {
	if event.QueueID != s.QueueID || event.QueueGeneration != s.QueueGeneration || event.EventSequence <= s.EventSequence {
		return false
	}
	s.EventSequence = event.EventSequence
	s.ReadyCount = event.ReadyCount
	s.AvailableSlots = event.AvailableSlots
	s.AvailableBytes = event.AvailableBytes
	s.Writable = event.Writable
	if event.EventType == EventQueueRetired {
		s.QueueState = QueueStateRetired
	}
	return true
}

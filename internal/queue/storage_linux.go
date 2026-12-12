package queue

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/perftrace"
)

type queueStorage struct {
	mu                sync.Mutex
	binaryTasks       bool
	tx                *sharedTransaction
	epoch             uint64
	readable          []*laneMemory
	outputsRevision   uint32
	cfg               config.QueueProcessConfig
	identity          controlIdentity
	instance          *queueInstance
	registry          *registryMemory
	journal           *transferJournal
	ledger            *requestLedger
	input             *laneMemory
	outputs           map[string]*laneMemory
	afterJournalState func(uint32)
	beforeRequest     func(ipc.IncomingRequest)
	checkProcess      func(int, uint64) (bool, error)
}

// openQueueStorage 打开 Queue 的共享存储。
// 参数：cfg 为用于本次操作的配置；identity 为用于校验部署一致性的身份信息；registrySlots 为控制区内注册表预留的记录数。
// 返回：指向 queueStorage 的引用；操作失败原因，成功时为 nil。
func openQueueStorage(cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int) (*queueStorage, error) {
	return openQueueStorageChecked(cfg, identity, registrySlots, nil)
}

// openQueueStorageChecked 按预期部署约束打开并验证 Queue 存储。
// 参数：cfg 为用于本次操作的配置；identity 为用于校验部署一致性的身份信息；registrySlots 为控制区内注册表预留的记录数；checkProcess 为用 PID 和启动刻度检查进程是否仍存活的回调。
// 返回：指向 queueStorage 的引用；操作失败原因，成功时为 nil。
func openQueueStorageChecked(cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int,
	checkProcess func(int, uint64) (bool, error),
) (*queueStorage, error) {
	return openQueueStorageFormat(cfg, identity, registrySlots, checkProcess, false)
}

// openQueueStorageFormat 打开指定任务记录格式的 Queue 存储。
// 二进制布局使用独立摘要，拒绝重开旧格式的持久控制区。
func openQueueStorageFormat(cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int,
	checkProcess func(int, uint64) (bool, error), binaryTasks bool,
) (*queueStorage, error) {
	return openQueueStorageMapping(context.Background(), cfg, identity, registrySlots, checkProcess, binaryTasks, nil)
}

func openQueueStorageMapping(ctx context.Context, cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int,
	checkProcess func(int, uint64) (bool, error), binaryTasks bool, granted *os.File,
) (*queueStorage, error) {
	attach := granted != nil
	if attach {
		defer func() {
			if granted != nil {
				_ = granted.Close()
			}
		}()
	}
	// 先计算输入 lane 和控制区各段的边界，并检查配置导致的容量溢出。
	layout, input, err := taskInputStorage(cfg)
	if err != nil {
		return nil, err
	}
	if registrySlots < 1 || registrySlots > (math.MaxInt-controlHeaderSize)/registryRecordSize {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Queue Registry capacity")
	}
	registryEnd := controlHeaderSize + registrySlots*registryRecordSize
	if cfg.TransferJournal.CapacityRecords > uint64((math.MaxInt-registryEnd)/journalRecordSize) {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Transfer Journal capacity")
	}
	journalEnd := registryEnd + int(cfg.TransferJournal.CapacityRecords)*journalRecordSize
	ledgerLayout, err := ledgerLayout(cfg)
	if err != nil {
		return nil, err
	}
	ledgerSize := ledgerLayout.clients * ledgerLayout.clientSize
	if ledgerSize > math.MaxInt-journalEnd {
		return nil, queueError(CodeQueueRecoveryFailed, "Control SHM size overflows")
	}
	// 把持久布局绑定到部署摘要，再打开控制区和各 lane 映射。
	identity.layoutDigest = storageLayoutDigest(cfg, registrySlots)
	if binaryTasks {
		layout.binaryTasks = true
		digest := sha256.New()
		digest.Write(identity.layoutDigest[:])
		digest.Write([]byte(sharedLaneMagic + "/unlock-sequence-v2"))
		copy(identity.layoutDigest[:], digest.Sum(nil))
	}
	controlSize := journalEnd + ledgerSize
	if binaryTasks {
		if controlSize > math.MaxInt-sharedTransactionSize {
			return nil, queueError(CodeQueueRecoveryFailed, "shared transaction state overflows")
		}
		controlSize += sharedTransactionSize
	}
	var instance *queueInstance
	var errOpen error
	if attach {
		instance = &queueInstance{}
		instance.control, errOpen = mapSharedMemoryFile(granted, controlSize, true)
	} else {
		instance, errOpen = openQueueInstance(cfg.Instance, identity, controlSize)
	}
	if errOpen != nil {
		return nil, errOpen
	}
	storage := &queueStorage{
		cfg: cfg, identity: identity, instance: instance, outputs: make(map[string]*laneMemory),
		checkProcess: checkProcess, binaryTasks: binaryTasks,
	}
	if binaryTasks {
		file := granted
		if file == nil {
			path, err := sharedMemoryPath(cfg.Instance.ControlSHMName)
			if err != nil {
				return nil, errors.Join(err, storage.close())
			}
			file, err = os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0)
			if err != nil {
				return nil, errors.Join(err, storage.close())
			}
		}
		granted = nil
		storage.tx = &sharedTransaction{lock: file, state: (*sharedTransactionState)(unsafe.Pointer(&instance.control.data[controlSize-sharedTransactionSize])), timerWait: os.Getenv("PHEROMONE_CHAIN_LOCK_TIMER") == "1"}
		if err := storage.tx.lockContext(ctx, perftrace.Record{Operation: "ATTACH"}); err != nil {
			return nil, errors.Join(err, storage.close())
		}
		// 使用独立打开的描述符互斥，打开期间禁止其他进程修改映射。
		defer func() {
			if fd := file.Fd(); fd != ^uintptr(0) {
				storage.tx.unlock(perftrace.Record{Operation: "ATTACH"})
			}
		}()
		if _, err := readControlHeader(instance.control.data, identity); err != nil {
			return nil, errors.Join(err, storage.close())
		}
		storage.epoch = atomic.LoadUint64(&storage.tx.state.Epoch)
		if attach && storage.epoch == 0 {
			return nil, errors.Join(queueError(CodeQueueProcessUnavailable, "shared Queue not ready"), storage.close())
		}
	}
	if err := storage.openInputMapping(layout, input, registryEnd, attach); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	if attach {
		err = storage.refreshSharedOutputs()
	} else {
		err = storage.openOutputs()
	}
	if err != nil {
		return nil, errors.Join(err, storage.close())
	}
	storage.ledger, err = openRequestLedger(instance.control.data[journalEnd:journalEnd+ledgerSize], ledgerLayout)
	if err != nil {
		return nil, errors.Join(err, storage.close())
	}
	// 先恢复跨 lane 的转移，再重放单 lane 决策，最后清扫残留槽位。
	storage.journal = &transferJournal{data: instance.control.data[registryEnd:journalEnd]}
	if !attach {
		if err := storage.recoverSharedState(); err != nil {
			return nil, errors.Join(err, storage.close())
		}
		if storage.tx != nil {
			storage.input.setSharedConsumer("")
			for _, lane := range storage.outputs {
				lane.setSharedConsumer("")
			}
			storage.epoch++
			atomic.StoreUint32(&storage.tx.state.Dirty, 0)
			atomic.StoreUint64(&storage.tx.state.Epoch, storage.epoch)
		}
	}
	return storage, nil
}

func (s *queueStorage) recoverSharedState() error {
	if err := s.recoverTransfers(); err != nil {
		return err
	}
	if err := s.recoverLaneDecisions(); err != nil {
		return err
	}
	return s.recoverLanes()
}

// refreshSharedOutputs 映射已发布的输出队列，由共享事务保护注册表快照。
func (s *queueStorage) refreshSharedOutputs() error {
	records, err := s.registry.read()
	if err != nil {
		return err
	}
	for id, lane := range s.outputs {
		entry, exists := records[id]
		if !exists || entry.generation != lane.layout.generation || loadState(s.registry.row(entry)) != registryPublished {
			if err := lane.close(); err != nil {
				return err
			}
			delete(s.outputs, id)
		}
	}
	for id, entry := range records {
		if entry.kind != QueueTypeTaskOutput || s.outputs[id] != nil || loadState(s.registry.row(entry)) != registryPublished {
			continue
		}
		lane, err := openLaneMemory(entry.shmName, s.outputLayout(entry), false)
		if err != nil {
			return err
		}
		s.outputs[id] = lane
	}
	if s.tx != nil {
		s.outputsRevision = s.tx.state.RegistryRevision
	}
	return nil
}

func (s *queueStorage) refreshOutputsIfChanged() error {
	if s.outputsRevision == s.tx.state.RegistryRevision {
		return nil
	}
	return s.refreshSharedOutputs()
}

func (s *queueStorage) markRegistryChanged() {
	if s.tx != nil {
		// Registry metadata and the revision are only read under flock.
		s.tx.state.RegistryRevision++
	}
}

// openOutputs 为注册表中记录的输出建立映射。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) openOutputs() error {
	records, err := s.registry.read()
	if err != nil {
		return err
	}
	for queueID, entry := range records {
		if entry.kind != QueueTypeTaskOutput {
			continue
		}
		if uint64(entry.capacity) != s.cfg.TaskOutput.CapacitySlotsPerProcess {
			return queueError(CodeQueueRecoveryFailed, "Task Output %q capacity differs from deployment", queueID)
		}
		row := s.registry.row(entry)
		var lane *laneMemory
		switch loadState(row) {
		case registryRetired:
			continue
		case registryUnlinking:
			if err := s.unlinkOutput(entry, row); err != nil {
				return queueError(CodeQueueRecoveryFailed, "resume Task Output unlink %q: %v", queueID, err)
			}
			continue
		case registryCreating:
			lane, err = s.publishOutput(entry, row)
		case registryPublished:
			lane, err = openLaneMemory(entry.shmName, s.outputLayout(entry), false)
		}
		if err != nil {
			return queueError(CodeQueueRecoveryFailed, "open registered Task Output %q: %v", queueID, err)
		}
		s.outputs[queueID] = lane
		if err := validateStoredSlots(lane); err != nil {
			return queueError(CodeQueueRecoveryFailed, "Task Output %q: %v", queueID, err)
		}
	}
	// An interrupted metadata write cannot own a lane: the create intent
	// must be published before a lane can be allocated.
	for offset := 0; offset < len(s.registry.data); offset += registryRecordSize {
		row := s.registry.data[offset : offset+registryRecordSize]
		if loadState(row) == registryWriting {
			storeState(row, registryFree)
		}
	}
	return nil
}

// taskInputStorage 取得目标任务输入存储。
// 参数：cfg 为用于本次操作的配置。
// 返回：任务输入 lane 布局、对应的注册记录及配置校验错误。
func taskInputStorage(cfg config.QueueProcessConfig) (laneLayout, registryRecord, error) {
	if cfg.TaskInput.CapacitySlots > math.MaxUint32 || cfg.Message.MaxPayloadBytes > math.MaxUint32 {
		return laneLayout{}, registryRecord{}, queueError(CodeInvalidArgument, "Task Input dimensions exceed the Queue ABI")
	}
	layout := laneLayout{
		generation: 1,
		capacity:   uint32(cfg.TaskInput.CapacitySlots),
		payload:    uint32(cfg.Message.MaxPayloadBytes),
		kind:       QueueTypeTaskInput,
	}
	if _, _, err := layout.sizes(); err != nil {
		return laneLayout{}, registryRecord{}, queueError(CodeInvalidArgument, "%v", err)
	}
	name := strings.TrimSuffix(cfg.Instance.ControlSHMName, "_control") + "_task_input"
	if _, err := sharedMemoryPath(name); err != nil {
		return laneLayout{}, registryRecord{}, queueError(CodeInvalidArgument, "%v", err)
	}
	return layout, registryRecord{kind: layout.kind, generation: layout.generation, capacity: layout.capacity, shmName: name}, nil
}

// openInput 打开任务输入 lane。
// 参数：layout 为laneLayout 值；input 为registryRecord 值；registryEnd 为控制区中注册表结束的字节偏移。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) openInput(layout laneLayout, input registryRecord, registryEnd int) error {
	return s.openInputMapping(layout, input, registryEnd, false)
}

func (s *queueStorage) openInputMapping(layout laneLayout, input registryRecord, registryEnd int, attach bool) error {
	registry, err := openRegistryMemory(s.instance.control.data[controlHeaderSize:registryEnd])
	if err != nil {
		return err
	}
	s.registry = registry
	records, err := registry.read()
	if err != nil {
		return err
	}
	if stored, exists := records[TaskInputQueueID]; exists {
		if stored != input {
			return queueError(CodeQueueRecoveryFailed, "Task Input configuration differs from the Registry")
		}
		s.input, err = openLaneMemory(input.shmName, layout, false)
		if err != nil {
			return queueError(CodeQueueRecoveryFailed, "open registered Task Input: %v", err)
		}
		if loadState(s.input.data[laneStateOffset:]) != laneActive {
			return queueError(CodeQueueRecoveryFailed, "registered Task Input is not ACTIVE")
		}
		return validateStoredSlots(s.input)
	}
	if attach || len(records) != 0 {
		return queueError(CodeQueueRecoveryFailed, "Queue Registry has no Task Input")
	}

	// The service cannot publish a message before the input Registry record
	// exists. An empty, valid lane may be left by an interrupted first boot.
	s.input, err = openLaneMemory(input.shmName, layout, true)
	if errors.Is(err, os.ErrExist) {
		s.input, err = openLaneMemory(input.shmName, layout, false)
		if err == nil {
			err = s.verifyUnpublishedInput()
		}
	}
	if err != nil {
		return queueError(CodeQueueRecoveryFailed, "initialize Task Input: %v", err)
	}
	// Any unfinished record in an otherwise empty Registry belongs to the
	// initial publication. Its lane was validated above before reusing it.
	for offset := 0; offset < len(registry.data); offset += registryRecordSize {
		row := registry.data[offset : offset+registryRecordSize]
		if loadState(row) == registryWriting {
			storeState(row, registryFree)
		}
	}
	return registry.add(input)
}

// Incomplete WRITING slots belong to journal recovery. Validation must leave
// their bytes intact until the Journal has resolved every reference.
// validateStoredSlots 校验已持久化的槽位。
// 参数：lane 为正在访问的共享内存队列。
// 返回：操作失败原因，成功时为 nil。
func validateStoredSlots(lane *laneMemory) error {
	for index := uint32(0); index < lane.layout.capacity; index++ {
		row, err := lane.slot(index)
		if err != nil {
			return err
		}
		switch loadState(row) {
		case SlotFree, SlotWriting:
		case SlotReady, SlotLeased, SlotAcked, SlotRejected:
			if _, _, err := checkSlotPayload(row); err != nil {
				return queueError(CodeQueueRecoveryFailed, "Queue slot %d: %v", index, err)
			}
		default:
			return queueError(CodeQueueRecoveryFailed, "invalid Queue slot state at index %d", index)
		}
	}
	return nil
}

// verifyUnpublishedInput 检查未完成发布的输入槽位是否可恢复。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) verifyUnpublishedInput() error {
	if loadState(s.input.data[laneStateOffset:]) != laneActive {
		return fmt.Errorf("unpublished Task Input is not ACTIVE")
	}
	for index := uint32(0); index < s.input.layout.capacity; index++ {
		slot, err := s.input.slot(index)
		if err != nil {
			return err
		}
		if loadState(slot) != SlotFree {
			return fmt.Errorf("unpublished Task Input has an occupied slot at index %d", index)
		}
	}
	return nil
}

// close 关闭 Queue 存储的所有映射。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) close() error {
	var err error
	for _, output := range s.outputs {
		err = errors.Join(err, output.close())
	}
	if s.input != nil {
		err = errors.Join(err, s.input.close())
	}
	if err != nil {
		return err
	}
	if s.tx != nil {
		return errors.Join(s.instance.close(), s.tx.lock.Close())
	}
	return s.instance.close()
}

// Transfer recovery must run first. It consumes all referenced WRITING slots
// before the remaining unpublished writes are discarded.
// recoverLanes 遍历 lane 恢复未完成操作。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) recoverLanes() error {
	now, err := ipc.MonotonicNowNS()
	if err != nil {
		return err
	}
	recoverLane(s.input, now)
	records, err := s.registry.read()
	if err != nil {
		return err
	}
	for id, lane := range s.outputs {
		recoverLane(lane, now)
		if loadState(lane.data[laneStateOffset:]) != laneActive {
			if err := s.finalizeRetiringOutput(records[id]); err != nil {
				return err
			}
		}
	}
	return nil
}

// recoverLane 恢复单条 lane 的中间状态。
// 参数：lane 为正在访问的共享内存队列；now 为用于计算时效的当前时间。
func recoverLane(lane *laneMemory, now uint64) {
	for index := uint32(0); index < lane.layout.capacity; index++ {
		slot, _ := lane.slot(index)
		if loadState(slot) == SlotWriting {
			storeState(slot, SlotFree)
		} else {
			expireLease(slot, now)
		}
	}
}

// Storage parameters are distinct from the application's ConfigDigest.
// Include values that affect offsets or the interpretation of live records.
// storageLayoutDigest 计算用于验证存储布局的配置摘要。
// 参数：cfg 为用于本次操作的配置；registrySlots 为控制区内注册表预留的记录数。
// 返回：共享区布局和容量策略的摘要。
func storageLayoutDigest(cfg config.QueueProcessConfig, registrySlots int) [32]byte {
	var data []byte
	for _, value := range []uint64{
		uint64(registrySlots),
		cfg.TaskInput.CapacitySlots, cfg.TaskInput.MaxInflight, cfg.TaskInput.LeaseDurationMS,
		cfg.TaskOutput.CapacitySlotsPerProcess, cfg.TaskOutput.MaxInflightPerProcess, cfg.TaskOutput.LeaseDurationMS,
		cfg.Message.MaxPayloadBytes, cfg.Message.MaxFrameBytes, cfg.TransferJournal.CapacityRecords,
		cfg.Idempotency.RequestResultCacheEntriesPerClient, cfg.Idempotency.RequestResultRetentionMS,
		cfg.Idempotency.MaxOutstandingRequestsPerClient, cfg.Idempotency.MaxRequestSequenceWindow, cfg.Idempotency.MaxClientInstances,
	} {
		data = binary.LittleEndian.AppendUint64(data, value)
	}
	return sha256.Sum256(data)
}

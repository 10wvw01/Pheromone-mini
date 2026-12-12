package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"

	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
)

// outputLayout 计算输出 lane 的共享内存布局。
// 参数：entry 为registryRecord 值。
// 返回：laneLayout 值。
func (s *queueStorage) outputLayout(entry registryRecord) laneLayout {
	return laneLayout{
		generation: entry.generation, capacity: entry.capacity,
		payload: uint32(s.cfg.Message.MaxPayloadBytes), kind: QueueTypeTaskOutput, binaryTasks: s.binaryTasks,
	}
}

// descriptor 生成输出 lane 对外描述。
// 参数：entry 为registryRecord 值；state 为读取或发布的状态值。
// 返回：QueueDescriptor 值。
func (s *queueStorage) descriptor(entry registryRecord, state string) QueueDescriptor {
	boot := hex.EncodeToString(s.identity.bootID[:])
	return QueueDescriptor{
		QueueID: entry.queueID(), OwnerProcessID: entry.processID, PID: int(entry.pid),
		StartTicks: entry.startTicks, NodeBootID: fmt.Sprintf("%s-%s-%s-%s-%s", boot[:8], boot[8:12], boot[12:16], boot[16:20], boot[20:]),
		ConfigDigest: hex.EncodeToString(s.identity.configDigest[:]), QueueGeneration: entry.generation,
		Capacity: entry.capacity, QueueState: state, SubscriptionState: SubscriptionStateUnsubscribed,
	}
}

// createTaskOutput 为指定所有者创建任务输出 lane。
// 参数：req 为本次调用的请求。
// 返回：QueueDescriptor 值；操作失败原因，成功时为 nil。
func (s *queueStorage) createTaskOutput(req CreateTaskOutputRequest) (QueueDescriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := registryRecord{kind: QueueTypeTaskOutput, processID: req.ProcessID, startTicks: req.StartTicks}
	identity := s.descriptor(entry, "")
	if req.NodeBootID != identity.NodeBootID || req.ConfigDigest != identity.ConfigDigest ||
		req.PID <= 0 || uint64(req.PID) > math.MaxUint32 ||
		s.cfg.TaskOutput.CapacitySlotsPerProcess > math.MaxUint32 {
		return QueueDescriptor{}, queueError(CodeInvalidArgument, "invalid Task Output deployment identity or PID")
	}
	entry.pid = uint32(req.PID)
	entry.capacity = uint32(s.cfg.TaskOutput.CapacitySlotsPerProcess)
	records, err := s.registry.read()
	if err != nil {
		return QueueDescriptor{}, err
	}
	if existing, ok := records[entry.queueID()]; ok {
		if existing.pid != entry.pid || existing.startTicks != entry.startTicks {
			return QueueDescriptor{}, queueError(CodeProcessIDConflict, "Task Output owner identity differs")
		}
		row := s.registry.row(existing)
		if loadState(row) == registryCreating {
			lane, err := s.publishOutput(existing, row)
			if err != nil {
				return QueueDescriptor{}, err
			}
			s.outputs[existing.queueID()] = lane
		}
		return s.descriptor(existing, s.outputState(existing)), nil
	}
	if s.checkProcess != nil {
		if req.ProcessID != process.ID(identity.NodeBootID, req.PID, req.StartTicks) {
			return QueueDescriptor{}, queueError(CodeProcessIDConflict, "noncanonical ProcessID")
		}
		alive, err := s.checkProcess(req.PID, req.StartTicks)
		if err != nil || !alive {
			return QueueDescriptor{}, queueError(CodeProcessIDConflict, "Task Output owner is not a verified live process")
		}
	}
	generation := binary.LittleEndian.Uint64(s.input.data[72:80])
	for _, existing := range records {
		generation = max(generation, existing.generation)
	}
	if generation == math.MaxUint64 {
		return QueueDescriptor{}, queueError(CodeQueueFull, "Queue Generation exhausted")
	}
	entry.generation = generation + 1
	// Hash the full deployment namespace and ProcessID to bound POSIX names.
	entry.shmName = outputSHMName(s.cfg.Instance.ControlSHMName, req.ProcessID)
	if _, _, err := s.outputLayout(entry).sizes(); err != nil {
		return QueueDescriptor{}, queueError(CodeInvalidArgument, "%v", err)
	}
	if err := s.registry.store(entry, registryCreating); IsCode(err, CodeQueueFull) {
		if err := s.reclaimRetiredRegistry(records); err != nil {
			return QueueDescriptor{}, err
		}
		if err := s.registry.store(entry, registryCreating); err != nil {
			return QueueDescriptor{}, err
		}
	} else if err != nil {
		return QueueDescriptor{}, err
	}
	storeUint64(s.input.data[72:80], entry.generation)
	lane, err := s.publishOutput(entry, s.registry.row(entry))
	if err != nil {
		return QueueDescriptor{}, err
	}
	s.outputs[entry.queueID()] = lane
	return s.descriptor(entry, QueueStateActive), nil
}

// publishOutput 公开已创建的输出 lane。
// 参数：entry 为registryRecord 值；row 为当前持久记录的字节视图。
// 返回：lane 的共享内存映射及布局；操作失败原因，成功时为 nil。
func (s *queueStorage) publishOutput(entry registryRecord, row []byte) (*laneMemory, error) {
	staging := entry.shmName + "_creating"
	if err := unlinkIfPresent(staging); err != nil {
		return nil, err
	}
	lane, err := openLaneMemory(entry.shmName, s.outputLayout(entry), false)
	if errors.Is(err, os.ErrNotExist) {
		lane, err = openLaneMemory(staging, s.outputLayout(entry), true)
		if err != nil {
			return nil, err
		}
		stagePath, _ := sharedMemoryPath(staging)
		finalPath, _ := sharedMemoryPath(entry.shmName)
		// Link only a fully initialized lane and never replace a named object.
		err = os.Link(stagePath, finalPath)
		if err == nil {
			err = unlinkIfPresent(staging)
		}
	}
	if err != nil {
		if lane != nil {
			err = errors.Join(err, lane.close())
		}
		return nil, err
	}
	if loadState(lane.data[laneStateOffset:]) != laneActive {
		return nil, errors.Join(queueError(CodeQueueRecoveryFailed, "unpublished Task Output is not ACTIVE"), lane.close())
	}
	for index := uint32(0); index < lane.layout.capacity; index++ {
		slot, _ := lane.slot(index)
		if loadState(slot) != SlotFree {
			return nil, errors.Join(queueError(CodeQueueRecoveryFailed, "unpublished Task Output has occupied slots"), lane.close())
		}
	}
	s.markRegistryChanged()
	storeState(row, registryPublished)
	return lane, nil
}

// outputState 读取输出 lane 当前状态。
// 参数：entry 为registryRecord 值。
// 返回：该操作生成或使用的文本。
func (s *queueStorage) outputState(entry registryRecord) string {
	lane := s.outputs[entry.queueID()]
	if lane == nil || loadState(lane.data[laneStateOffset:]) == laneRetired {
		return QueueStateRetired
	}
	if loadState(lane.data[laneStateOffset:]) == laneRetiring {
		return QueueStateRetiring
	}
	return QueueStateActive
}

// listTaskOutputs 列举已注册的任务输出。
// 返回：一组 QueueDescriptor；操作失败原因，成功时为 nil。
func (s *queueStorage) listTaskOutputs() ([]QueueDescriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	records, err := s.registry.read()
	if err != nil {
		return nil, err
	}
	outputs := make([]QueueDescriptor, 0, len(records)-1)
	for _, entry := range records {
		if entry.kind != QueueTypeTaskOutput || loadState(s.registry.row(entry)) == registryCreating {
			continue
		}
		outputs = append(outputs, s.descriptor(entry, s.outputState(entry)))
	}
	sort.Slice(outputs, func(i, j int) bool { return outputs[i].QueueID < outputs[j].QueueID })
	return outputs, nil
}

// beginOutputRetirement and finishOutputRetirement run under s.mu. The
// service must settle the Journal and terminate pending deliveries between them.
// beginOutputRetirement 启动指定输出 lane 的退役。
// 参数：req 为本次调用的请求。
// 返回：registryRecord 值；操作失败原因，成功时为 nil。
func (s *queueStorage) beginOutputRetirement(req RetireTaskOutputRequest) (registryRecord, error) {
	id := outputQueuePrefix + req.ProcessID
	if req.QueueID != id || req.ProcessID == "" || strings.ContainsAny(req.ProcessID, "/\x00") || req.QueueGeneration == 0 || req.ReasonCode == "" {
		return registryRecord{}, queueError(CodeInvalidArgument, "invalid Task Output retirement identity")
	}
	records, err := s.registry.read()
	if err != nil {
		return registryRecord{}, err
	}
	entry, ok := records[id]
	if !ok || loadState(s.registry.row(entry)) == registryCreating {
		return registryRecord{}, queueError(CodeQueueNotFound, "Task Output %q is not registered", id)
	}
	if entry.generation != req.QueueGeneration {
		return registryRecord{}, queueError(CodeQueueGenerationMismatch, "Task Output generation differs")
	}
	if lane := s.outputs[id]; lane != nil && loadState(lane.data[laneStateOffset:]) == laneActive {
		storeState(lane.data[laneStateOffset:], laneRetiring)
	}
	return entry, nil
}

// finishOutputRetirement 收尾输出 lane 的退役并更新状态。
// 参数：entry 为registryRecord 值。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) finishOutputRetirement(entry registryRecord) error {
	row := s.registry.row(entry)
	if loadState(row) == registryRetired {
		return nil
	}
	if lane := s.outputs[entry.queueID()]; lane != nil {
		if loadState(lane.data[laneStateOffset:]) == laneActive {
			return queueError(CodeInvalidArgument, "Task Output must enter RETIRING before cleanup")
		}
		for index := uint32(0); index < lane.layout.capacity; index++ {
			slot, _ := lane.slot(index)
			switch loadState(slot) {
			case SlotFree, SlotAcked, SlotRejected:
			default:
				return queueError(CodeQueueRecoveryFailed, "Task Output retirement has unsettled slot %d", index)
			}
		}
		storeState(lane.data[laneStateOffset:], laneRetired)
		s.markRegistryChanged()
		storeState(row, registryUnlinking)
		if err := lane.close(); err != nil {
			return err
		}
		delete(s.outputs, entry.queueID())
	}
	return s.unlinkOutput(entry, row)
}

// unlinkOutput 删除输出 lane 所用的共享内存对象。
// 参数：entry 为registryRecord 值；row 为当前持久记录的字节视图。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) unlinkOutput(entry registryRecord, row []byte) error {
	if err := unlinkIfPresent(entry.shmName); err != nil {
		return err
	}
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return err
	}
	storeUint64(row[registryRetiredAt:], now)
	storeState(row, registryRetired)
	return nil
}

// unlinkIfPresent 删除共享内存对象并容许其已不存在。
// 参数：name 为该操作生成或使用的文本。
// 返回：操作失败原因，成功时为 nil。
func unlinkIfPresent(name string) error {
	err := unlinkSharedMemory(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// retireTaskOutput 退役指定任务输出。
// 参数：req 为本次调用的请求。
// 返回：QueueDescriptor 值；操作失败原因，成功时为 nil。
func (s *queueStorage) retireTaskOutput(req RetireTaskOutputRequest) (QueueDescriptor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, err := s.beginOutputRetirement(req)
	if err != nil {
		return QueueDescriptor{}, err
	}
	// Transfers share this lock. A previously interrupted internal operation
	// might still own a reservation, so settle all references before unlink.
	if err := s.recoverTransfers(); err != nil {
		return QueueDescriptor{}, err
	}
	if err := s.finalizeRetiringOutput(entry); err != nil {
		return QueueDescriptor{}, err
	}
	return s.descriptor(entry, QueueStateRetired), nil
}

// finalizeRetiringOutput 在可回收时完成正在退役的输出。
// 参数：entry 为registryRecord 值。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) finalizeRetiringOutput(entry registryRecord) error {
	if lane := s.outputs[entry.queueID()]; lane != nil {
		for index := uint32(0); index < lane.layout.capacity; index++ {
			slot, _ := lane.slot(index)
			switch loadState(slot) {
			case SlotReady, SlotLeased:
				commitSettlement(slot, SlotRejected, "TARGET_PROCESS_EXITED")
			}
		}
	}
	return s.finishOutputRetirement(entry)
}

// outputSHMName 生成输出 lane 的共享内存名称。
// 参数：controlName 为控制区共享内存对象名；processID 为用于识别业务进程实例的标识。
// 返回：由队列实例和所有者标识派生的共享对象名称。
func outputSHMName(controlName, processID string) string {
	name := sha256.Sum256([]byte(controlName + "\x00" + processID))
	return fmt.Sprintf("/pheromone_output_%x", name)
}

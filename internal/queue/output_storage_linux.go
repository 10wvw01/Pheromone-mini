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

func (s *queueStorage) outputLayout(entry registryRecord) laneLayout {
	return laneLayout{
		generation: entry.generation, capacity: entry.capacity,
		payload: uint32(s.cfg.Message.MaxPayloadBytes), kind: QueueTypeTaskOutput,
	}
}

func (s *queueStorage) descriptor(entry registryRecord, state string) QueueDescriptor {
	boot := hex.EncodeToString(s.identity.bootID[:])
	return QueueDescriptor{
		QueueID: entry.queueID(), OwnerProcessID: entry.processID, PID: int(entry.pid),
		StartTicks: entry.startTicks, NodeBootID: fmt.Sprintf("%s-%s-%s-%s-%s", boot[:8], boot[8:12], boot[12:16], boot[16:20], boot[20:]),
		ConfigDigest: hex.EncodeToString(s.identity.configDigest[:]), QueueGeneration: entry.generation,
		Capacity: entry.capacity, QueueState: state, SubscriptionState: SubscriptionStateUnsubscribed,
	}
}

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
	storeState(row, registryPublished)
	return lane, nil
}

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
		storeState(row, registryUnlinking)
		if err := lane.close(); err != nil {
			return err
		}
		delete(s.outputs, entry.queueID())
	}
	return s.unlinkOutput(entry, row)
}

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

func unlinkIfPresent(name string) error {
	err := unlinkSharedMemory(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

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

func outputSHMName(controlName, processID string) string {
	name := sha256.Sum256([]byte(controlName + "\x00" + processID))
	return fmt.Sprintf("/pheromone_output_%x", name)
}

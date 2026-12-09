package queue

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
)

type queueStorage struct {
	mu                sync.Mutex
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

func openQueueStorage(cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int) (*queueStorage, error) {
	return openQueueStorageChecked(cfg, identity, registrySlots, nil)
}

func openQueueStorageChecked(cfg config.QueueProcessConfig, identity controlIdentity, registrySlots int,
	checkProcess func(int, uint64) (bool, error),
) (*queueStorage, error) {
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
	identity.layoutDigest = storageLayoutDigest(cfg, registrySlots)
	instance, err := openQueueInstance(cfg.Instance, identity, journalEnd+ledgerSize)
	if err != nil {
		return nil, err
	}
	storage := &queueStorage{
		cfg: cfg, identity: identity, instance: instance, outputs: make(map[string]*laneMemory), checkProcess: checkProcess,
	}
	if err := storage.openInput(layout, input, registryEnd); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	if err := storage.openOutputs(); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	storage.ledger, err = openRequestLedger(instance.control.data[journalEnd:], ledgerLayout)
	if err != nil {
		return nil, errors.Join(err, storage.close())
	}
	storage.journal = &transferJournal{data: instance.control.data[registryEnd:journalEnd]}
	if err := storage.recoverTransfers(); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	if err := storage.recoverLaneDecisions(); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	if err := storage.recoverLanes(); err != nil {
		return nil, errors.Join(err, storage.close())
	}
	return storage, nil
}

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

func (s *queueStorage) openInput(layout laneLayout, input registryRecord, registryEnd int) error {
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
	if len(records) != 0 {
		return queueError(CodeQueueRecoveryFailed, "Queue Registry contains outputs but has no Task Input")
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
	return s.instance.close()
}

// Transfer recovery must run first. It consumes all referenced WRITING slots
// before the remaining unpublished writes are discarded.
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

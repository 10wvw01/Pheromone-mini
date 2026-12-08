//go:build linux

package journal

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"triggerEngine/internal/contract"
	shmqueue "triggerEngine/internal/shmqueue"
)

const (
	journalMagic      uint64 = 0x504f43334a4e4c31 // POC3JNL1
	journalVersion    uint32 = 2
	journalHeaderSize        = 64
	recordSlotHeader         = 16
	recordPayloadMax         = 8192
	recordSlotSize           = recordSlotHeader + recordPayloadMax
	slotEmpty         uint32 = 0
	slotWriting       uint32 = 1
	slotCommitted     uint32 = 2
)

var (
	ErrJournalFull           = errors.New("task journal full")
	ErrTaskNotFound          = errors.New("task not found")
	ErrTaskIDConflict        = errors.New("task ID already exists with different immutable payload")
	ErrStateConflict         = errors.New("task state conflict")
	ErrIllegalTransition     = errors.New("illegal task state transition")
	ErrJournalCorrupt        = errors.New("task journal corrupt")
	ErrJournalConfigMismatch = errors.New("task journal capacity/configuration mismatch")
)

type State string

const (
	Created       State = "CREATED"
	LocalAccepted State = "LOCAL_ACCEPTED"
	InputQueued   State = "INPUT_QUEUED"
	NodePending   State = "NODE_PENDING"
	OutputPending State = "OUTPUT_PENDING"
	OutputQueued  State = "OUTPUT_QUEUED"
	Accepted      State = "ACCEPTED"
	Running       State = "RUNNING"
	RetryPending  State = "RETRY_PENDING"
	Completed     State = "COMPLETED"
	Failed        State = "FAILED"
	Expired       State = "EXPIRED"
)

type Task = contract.TaskEnvelope

type Record struct {
	SourceCheck             *ResourceCheck   `json:"source_check,omitempty"`
	TargetCheck             *ResourceCheck   `json:"target_check,omitempty"`
	InputWriteAttempts      uint32           `json:"input_write_attempts,omitempty"`
	Task                    Task             `json:"task"`
	State                   State            `json:"state"`
	Version                 uint64           `json:"version"`
	NodeClaimedAt           time.Time        `json:"node_claimed_at,omitempty"`
	TargetProcessID         string           `json:"target_process_id,omitempty"`
	TargetProcessInstanceID string           `json:"target_process_instance_id,omitempty"`
	DeliveryAttempt         uint32           `json:"delivery_attempt"`
	ExecutionAttempt        uint32           `json:"execution_attempt"`
	QueueWriteAttempts      uint32           `json:"queue_write_attempts"`
	AttemptWrites           uint32           `json:"attempt_writes"`
	RejectedAttempt         uint32           `json:"rejected_attempt"`
	RejectedLoads           map[string]int64 `json:"rejected_loads,omitempty"`
	CreatedAt               time.Time        `json:"created_at"`
	UpdatedAt               time.Time        `json:"updated_at"`
	LastError               string           `json:"last_error,omitempty"`
}

type Journal struct {
	name     string
	region   *shmqueue.Region
	capacity uint32
}

func OpenOrCreate(name string, capacity uint32) (*Journal, error) {
	if capacity == 0 || capacity > 65535 {
		return nil, errors.New("journal capacity must be in [1,65535]")
	}
	if r, err := shmqueue.OpenRegion(name); err == nil {
		j := &Journal{name: name, region: r}
		if err := j.validate(); err != nil {
			_ = r.Close()
			return nil, err
		}
		if j.capacity != capacity {
			_ = r.Close()
			return nil, ErrJournalConfigMismatch
		}
		return j, nil
	} else if !errors.Is(err, syscall.ENOENT) {
		return nil, err
	}
	size := int64(journalHeaderSize) + int64(capacity)*2*recordSlotSize
	r, err := shmqueue.CreateRegion(name, size)
	if err != nil {
		if errors.Is(err, syscall.EEXIST) {
			r, err = shmqueue.OpenRegion(name)
			if err == nil {
				j := &Journal{name: name, region: r}
				if e := j.validate(); e != nil {
					_ = r.Close()
					return nil, e
				}
				if j.capacity != capacity {
					_ = r.Close()
					return nil, ErrJournalConfigMismatch
				}
				return j, nil
			}
		}
		return nil, err
	}
	j := &Journal{name: name, region: r, capacity: capacity}
	if err := r.WithLock(func(mem []byte) error {
		binary.LittleEndian.PutUint64(mem[0:8], journalMagic)
		binary.LittleEndian.PutUint32(mem[8:12], journalVersion)
		binary.LittleEndian.PutUint32(mem[12:16], capacity)
		binary.LittleEndian.PutUint32(mem[16:20], recordSlotSize)
		binary.LittleEndian.PutUint32(mem[20:24], recordPayloadMax)
		return nil
	}); err != nil {
		_ = r.Close()
		_ = shmqueue.UnlinkRegion(name)
		return nil, err
	}
	return j, nil
}

func Open(name string) (*Journal, error) {
	r, err := shmqueue.OpenRegion(name)
	if err != nil {
		return nil, err
	}
	j := &Journal{name: name, region: r}
	if err := j.validate(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return j, nil
}

func (j *Journal) validate() error {
	return j.region.WithLock(func(mem []byte) error {
		if len(mem) < journalHeaderSize || binary.LittleEndian.Uint64(mem[0:8]) != journalMagic || binary.LittleEndian.Uint32(mem[8:12]) != journalVersion {
			return ErrJournalCorrupt
		}
		cap := binary.LittleEndian.Uint32(mem[12:16])
		slotSize := binary.LittleEndian.Uint32(mem[16:20])
		payloadMax := binary.LittleEndian.Uint32(mem[20:24])
		expected := int64(journalHeaderSize) + int64(cap)*2*int64(slotSize)
		if cap == 0 || slotSize != recordSlotSize || payloadMax != recordPayloadMax || expected != int64(len(mem)) {
			return ErrJournalCorrupt
		}
		j.capacity = cap
		return nil
	})
}

func (j *Journal) Close() error  { return j.region.Close() }
func (j *Journal) Unlink() error { return shmqueue.UnlinkRegion(j.name) }

func (j *Journal) pairOffset(index uint32, copyIndex int) int {
	return journalHeaderSize + int(index)*2*recordSlotSize + copyIndex*recordSlotSize
}

func readSlot(mem []byte, off int) (Record, uint64, bool, error) {
	var rec Record
	state := atomic.LoadUint32((*uint32)(unsafe.Pointer(&mem[off])))
	if state == slotEmpty || state == slotWriting {
		return rec, 0, false, nil
	}
	if state != slotCommitted {
		return rec, 0, false, ErrJournalCorrupt
	}
	n := binary.LittleEndian.Uint32(mem[off+4 : off+8])
	version := binary.LittleEndian.Uint64(mem[off+8 : off+16])
	if n == 0 || n > recordPayloadMax {
		return rec, 0, false, ErrJournalCorrupt
	}
	if err := json.Unmarshal(mem[off+recordSlotHeader:off+recordSlotHeader+int(n)], &rec); err != nil {
		return rec, 0, false, fmt.Errorf("%w: %v", ErrJournalCorrupt, err)
	}
	if rec.Version != version {
		return rec, 0, false, ErrJournalCorrupt
	}
	return rec, version, true, nil
}

func readPair(mem []byte, index uint32) (Record, int, bool, error) {
	off0, off1 := journalHeaderSize+int(index)*2*recordSlotSize, journalHeaderSize+(int(index)*2+1)*recordSlotSize
	r0, v0, ok0, err := readSlot(mem, off0)
	if err != nil {
		return Record{}, 0, false, err
	}
	r1, v1, ok1, err := readSlot(mem, off1)
	if err != nil {
		return Record{}, 0, false, err
	}
	if !ok0 && !ok1 {
		return Record{}, 0, false, nil
	}
	if ok1 && (!ok0 || v1 > v0) {
		return r1, 1, true, nil
	}
	return r0, 0, true, nil
}

func writeSlot(mem []byte, off int, rec Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(payload) > recordPayloadMax {
		return fmt.Errorf("journal record too large: %d > %d", len(payload), recordPayloadMax)
	}
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&mem[off])), slotWriting)
	binary.LittleEndian.PutUint32(mem[off+4:off+8], uint32(len(payload)))
	binary.LittleEndian.PutUint64(mem[off+8:off+16], rec.Version)
	copy(mem[off+recordSlotHeader:off+recordSlotHeader+len(payload)], payload)
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&mem[off])), slotCommitted)
	return nil
}

// EqualTask ignores time representation details (location and monotonic clock).
func EqualTask(a, b Task) bool {
	if !a.Deadline.Equal(b.Deadline) {
		return false
	}
	a.Deadline, b.Deadline = time.Time{}, time.Time{}
	return a == b
}

func (j *Journal) Create(task Task) (Record, bool, error) {
	if strings.TrimSpace(task.TaskID) == "" {
		return Record{}, false, errors.New("TaskID is required")
	}
	var result Record
	created := false
	err := j.region.WithLock(func(mem []byte) error {
		free := -1
		for i := uint32(0); i < j.capacity; i++ {
			rec, _, ok, err := readPair(mem, i)
			if err != nil {
				return err
			}
			if !ok {
				if free < 0 {
					free = int(i)
				}
				continue
			}
			if rec.Task.TaskID == task.TaskID {
				if !EqualTask(rec.Task, task) {
					return ErrTaskIDConflict
				}
				result = rec
				return nil
			}
		}
		if free < 0 {
			return ErrJournalFull
		}
		now := time.Now()
		result = Record{Task: task, State: Created, Version: 1, CreatedAt: now, UpdatedAt: now}
		if err := writeSlot(mem, j.pairOffset(uint32(free), 0), result); err != nil {
			return err
		}
		created = true
		return nil
	})
	return result, created, err
}

func (j *Journal) Get(taskID string) (Record, error) {
	var result Record
	err := j.region.WithLock(func(mem []byte) error {
		for i := uint32(0); i < j.capacity; i++ {
			rec, _, ok, err := readPair(mem, i)
			if err != nil {
				return err
			}
			if ok && rec.Task.TaskID == taskID {
				result = rec
				return nil
			}
		}
		return ErrTaskNotFound
	})
	return result, err
}

func (j *Journal) List() ([]Record, error) {
	var records []Record
	err := j.region.WithLock(func(mem []byte) error {
		for i := uint32(0); i < j.capacity; i++ {
			rec, _, ok, err := readPair(mem, i)
			if err != nil {
				return err
			}
			if ok {
				records = append(records, rec)
			}
		}
		return nil
	})
	sort.Slice(records, func(i, k int) bool { return records[i].CreatedAt.Before(records[k].CreatedAt) })
	return records, err
}

func allowed(from, to State) bool {
	switch from {
	case Created:
		return to == LocalAccepted || to == InputQueued || to == NodePending || to == RetryPending || to == Failed || to == Expired
	case LocalAccepted:
		return to == Running || to == RetryPending || to == Failed
	case InputQueued:
		return to == NodePending || to == RetryPending || to == Failed || to == Expired
	case NodePending:
		return to == OutputPending || to == LocalAccepted || to == RetryPending || to == Failed || to == Expired
	case OutputPending:
		return to == OutputQueued || to == Accepted || to == NodePending || to == RetryPending || to == Failed || to == Expired
	case OutputQueued:
		return to == Accepted || to == NodePending || to == RetryPending || to == Failed || to == Expired
	case Accepted:
		return to == Running || to == RetryPending || to == Failed
	case Running:
		return to == Completed || to == Failed || to == RetryPending
	case RetryPending:
		return to == LocalAccepted || to == InputQueued || to == NodePending || to == OutputPending || to == Failed || to == Expired
	default:
		return false
	}
}

func (j *Journal) Transition(taskID string, expected, next State, patch func(*Record)) (Record, error) {
	return j.transition(taskID, expected, 0, next, patch)
}

// CompareAndSwap guards both state and version to prevent ABA across deliveries.
func (j *Journal) CompareAndSwap(old Record, next State, patch func(*Record)) (Record, error) {
	return j.transition(old.Task.TaskID, old.State, old.Version, next, patch)
}

func (j *Journal) transition(taskID string, expected State, version uint64, next State, patch func(*Record)) (Record, error) {
	var result Record
	err := j.region.WithLock(func(mem []byte) error {
		for i := uint32(0); i < j.capacity; i++ {
			rec, active, ok, err := readPair(mem, i)
			if err != nil {
				return err
			}
			if !ok || rec.Task.TaskID != taskID {
				continue
			}
			if rec.State != expected || (version != 0 && rec.Version != version) {
				return fmt.Errorf("%w: task=%s got=%s expected=%s", ErrStateConflict, taskID, rec.State, expected)
			}
			if !allowed(expected, next) && !(version != 0 && expected == next && (expected == OutputPending || expected == Created || expected == OutputQueued)) {
				return fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, expected, next)
			}
			rec.State = next
			rec.Version++
			rec.UpdatedAt = time.Now()
			if patch != nil {
				patch(&rec)
			}
			dst := 1 - active
			if err := writeSlot(mem, j.pairOffset(i, dst), rec); err != nil {
				return err
			}
			result = rec
			return nil
		}
		return ErrTaskNotFound
	})
	return result, err
}

func (j *Journal) Recoverable() ([]Record, error) {
	records, err := j.List()
	if err != nil {
		return nil, err
	}
	out := make([]Record, 0, len(records))
	for _, r := range records {
		switch r.State {
		case Created, InputQueued, NodePending, OutputPending, OutputQueued, RetryPending:
			out = append(out, r)
		}
	}
	return out, nil
}

func RecoverProcess(j *Journal, processInstanceID, reason string) ([]Record, error) {
	records, err := j.List()
	if err != nil {
		return nil, err
	}
	var recovered []Record
	for _, rec := range records {
		if rec.TargetProcessInstanceID != processInstanceID {
			continue
		}
		if rec.State != LocalAccepted && rec.State != Accepted && rec.State != Running && rec.State != OutputPending && rec.State != OutputQueued {
			continue
		}
		updated, err := j.CompareAndSwap(rec, RetryPending, func(r *Record) { r.LastError = reason })
		if err != nil {
			return recovered, err
		}
		recovered = append(recovered, updated)
	}
	return recovered, nil
}

// ResourceCheck is task-specific telemetry, not a global load snapshot.
type ResourceCheck struct {
	At               time.Time `json:"at"`
	CPUAvailable     float64   `json:"cpu_available"`
	MemoryAvailable  uint64    `json:"memory_available"`
	DiskAvailable    uint64    `json:"disk_available"`
	NetworkAvailable float64   `json:"network_available"`
	VisibleGPU       int       `json:"visible_gpu"`
	MaxGPUFreeBytes  uint64    `json:"max_gpu_free_bytes"`
	Dimension        string    `json:"dimension,omitempty"`
	Error            string    `json:"error,omitempty"`
}

func (j *Journal) RecordCheck(taskID, id, instance string, delivery uint32, check ResourceCheck) error {
	for i := 0; i < 4; i++ {
		r, err := j.Get(taskID)
		if err != nil {
			return err
		}
		if delivery == 0 {
			if r.Task.SourceProcessInstanceID != instance || r.State != Created {
				return ErrStateConflict
			}
		} else if r.TargetProcessID != id || r.TargetProcessInstanceID != instance ||
			r.DeliveryAttempt != delivery || (r.State != OutputPending && r.State != OutputQueued) {
			return ErrStateConflict
		}
		_, err = j.CompareAndSwap(r, r.State, func(r *Record) {
			if delivery == 0 {
				r.SourceCheck = &check
			} else {
				r.TargetCheck = &check
			}
		})
		if !errors.Is(err, ErrStateConflict) {
			return err
		}
	}
	return ErrStateConflict
}

// Terminal records are retained for diagnostic queries. Clear the obsolete
// copy first so process death during reclamation cannot resurrect an older
// nonterminal state. Missing records may never be reconstructed from queues.
func Terminal(s State) bool { return s == Completed || s == Failed || s == Expired }

func (j *Journal) Reclaim(cutoff time.Time) (int, error) {
	n := 0
	err := j.region.WithLock(func(mem []byte) error {
		for i := uint32(0); i < j.capacity; i++ {
			r, active, ok, err := readPair(mem, i)
			if err != nil {
				return err
			}
			if !ok || !Terminal(r.State) || r.UpdatedAt.After(cutoff) {
				continue
			}
			old, latest := j.pairOffset(i, 1-active), j.pairOffset(i, active)
			atomic.StoreUint32((*uint32)(unsafe.Pointer(&mem[old])), slotEmpty)
			atomic.StoreUint32((*uint32)(unsafe.Pointer(&mem[latest])), slotEmpty)
			n++
		}
		return nil
	})
	return n, err
}

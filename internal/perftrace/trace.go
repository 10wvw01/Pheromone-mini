// Package perftrace records optional process-local observations. Correlation
// uses existing application and protocol identifiers and never travels on the wire.
package perftrace

import (
	"bufio"
	"encoding/json"
	"errors"
	"math"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"

	"triggerEngine/internal/contract"
)

type Record struct {
	Stage      string     `json:"stage"`
	At         uint64     `json:"timestamp_ns"`
	TaskID     string     `json:"task_id,omitempty"`
	Session    string     `json:"session_id,omitempty"`
	Data       string     `json:"data_addr,omitempty"`
	App        string     `json:"app_name,omitempty"`
	Func       string     `json:"func_name,omitempty"`
	SO         string     `json:"so_name,omitempty"`
	Producer   string     `json:"producer_task_id,omitempty"`
	Request    string     `json:"request_id,omitempty"`
	Delivery   string     `json:"delivery_id,omitempty"`
	Transfer   string     `json:"transfer_id,omitempty"`
	Queue      string     `json:"queue_id,omitempty"`
	Generation uint64     `json:"queue_generation,omitempty"`
	Event      string     `json:"event_id,omitempty"`
	Sequence   uint64     `json:"event_sequence,omitempty"`
	Attempt    uint32     `json:"attempt,omitempty"`
	Operation  string     `json:"operation,omitempty"`
	Process    string     `json:"related_process_id,omitempty"`
	Reason     string     `json:"reason_code,omitempty"`
	Result     string     `json:"result,omitempty"`
	Value      uint64     `json:"value,omitempty"`
	Number     float64    `json:"number,omitempty"`
	EnqueueID  uint64     `json:"enqueue_id,omitempty"`
	QueueDepth QueueDepth `json:"queue_depth,omitzero"`
	WakeID     uint64     `json:"wake_id,omitempty"`
	WakeState  string     `json:"wake_state,omitempty"`
}

type QueueDepth struct {
	Capacity int `json:"capacity"`
	Before   int `json:"before"`
	After    int `json:"after"`
}

type recorder struct {
	records []Record
	next    atomic.Uint64
	failed  atomic.Uint64
	active  atomic.Int64
	stopped atomic.Bool
}

var mode = os.Getenv("PHEROMONE_PERF_TRACE")
var output = os.Getenv("PHEROMONE_PERF_FILE")
var buffer = newRecorder()
var processID atomic.Pointer[string]

func SetProcessID(id string) {
	if buffer != nil && id != "" {
		processID.Store(&id)
	}
}

func newRecorder() *recorder {
	if output == "" || (mode != "1" && mode != "detail") {
		return nil
	}
	capacity, err := strconv.Atoi(os.Getenv("PHEROMONE_PERF_CAPACITY"))
	if err != nil || capacity < 1 {
		capacity = 131072
	}
	return &recorder{records: make([]Record, capacity)}
}

func Enabled() bool  { return buffer != nil }
func Detailed() bool { return buffer != nil && mode == "detail" }

func Now() uint64 {
	if buffer == nil {
		return 0
	}
	at, err := rawNow()
	if err != nil {
		buffer.failed.Add(1)
		return 0
	}
	return at
}

func Mark(stage string, r Record) { Save(Now(), stage, r) }
func Detail(stage string, r Record) {
	if Detailed() {
		Mark(stage, r)
	}
}

func Save(at uint64, stage string, r Record) {
	if at == 0 || buffer == nil || buffer.stopped.Load() {
		return
	}
	buffer.active.Add(1)
	if !buffer.stopped.Load() {
		index := buffer.next.Add(1) - 1
		if index < uint64(len(buffer.records)) {
			r.At, r.Stage = at, stage
			buffer.records[index] = r
		}
	}
	buffer.active.Add(-1)
}

func Task(t contract.TaskInvocation) Record {
	return Record{TaskID: t.TaskID, Session: t.SessionID, Data: t.DataAddr, App: t.AppName, Func: t.FuncName, SO: t.SOName}
}

func Forward(t contract.ForwardTask) Record {
	return Record{TaskID: t.TaskID, Session: t.SessionID, Data: t.DataAddr, App: t.AppName, Func: t.FuncName, SO: t.SOName}
}

func Event(e contract.DataReadyEvent) Record {
	return Record{Session: e.SessionID, Data: e.DataAddr, App: e.AppName, Result: e.Bucket}
}

type scopeKey struct{}

// ScopeKey identifies an optional in-process Resource Probe context value.
var ScopeKey scopeKey

// Flush is called at process shutdown. The active-writer count establishes
// visibility before export and handles late diagnostic goroutines without locks.
func Flush() (err error) {
	if buffer == nil || buffer.stopped.Swap(true) {
		return nil
	}
	for buffer.active.Load() != 0 {
		runtime.Gosched()
	}
	count := buffer.next.Load()
	n := min(count, uint64(len(buffer.records)))
	file, err := os.Create(output)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	writer := bufio.NewWriterSize(file, 256<<10)
	enc := json.NewEncoder(writer)
	pid, role := os.Getpid(), os.Getenv("PHEROMONE_PERF_ROLE")
	id := role + ":" + strconv.Itoa(pid)
	if registered := processID.Load(); registered != nil {
		id = *registered
	}
	meta := struct {
		Stage        string `json:"stage"`
		PID          int    `json:"pid"`
		Role         string `json:"process_role"`
		ProcessID    string `json:"process_id"`
		GOMAXPROCS   int    `json:"gomaxprocs"`
		Clock        string `json:"clock"`
		Mode         string `json:"mode"`
		HotPathDebug bool   `json:"hotpath_debug"`
		Count        uint64 `json:"recorded"`
		Dropped      uint64 `json:"dropped"`
		ClockErrors  uint64 `json:"clock_errors"`
	}{"meta", pid, role, id, runtime.GOMAXPROCS(0), "CLOCK_MONOTONIC_RAW", mode,
		os.Getenv("PHEROMONE_HOTPATH_DEBUG") != "0", n, count - n, buffer.failed.Load()}
	if err = enc.Encode(meta); err != nil {
		return err
	}
	row := struct {
		*Record
		Role string `json:"process_role"`
		ID   string `json:"process_id"`
	}{Role: role, ID: id}
	for i := uint64(0); i < n; i++ {
		record := &buffer.records[i]
		if math.IsNaN(record.Number) || math.IsInf(record.Number, 0) {
			// An unlimited CPU or an unconstrained candidate can have an infinite score.
			record.Number = 0
			record.Result = "nonfinite"
		}
		row.Record = record
		if err = enc.Encode(row); err != nil {
			return err
		}
	}
	return writer.Flush()
}

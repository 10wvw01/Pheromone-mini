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
	Stage            string             `json:"stage"`
	At               uint64             `json:"timestamp_ns"`
	TaskID           string             `json:"task_id,omitempty"`
	Session          string             `json:"session_id,omitempty"`
	Data             string             `json:"data_addr,omitempty"`
	App              string             `json:"app_name,omitempty"`
	Func             string             `json:"func_name,omitempty"`
	SO               string             `json:"so_name,omitempty"`
	Producer         string             `json:"producer_task_id,omitempty"`
	Request          string             `json:"request_id,omitempty"`
	Delivery         string             `json:"delivery_id,omitempty"`
	Transfer         string             `json:"transfer_id,omitempty"`
	Queue            string             `json:"queue_id,omitempty"`
	Generation       uint64             `json:"queue_generation,omitempty"`
	Event            string             `json:"event_id,omitempty"`
	Sequence         uint64             `json:"event_sequence,omitempty"`
	Attempt          uint32             `json:"attempt,omitempty"`
	Operation        string             `json:"operation,omitempty"`
	Process          string             `json:"related_process_id,omitempty"`
	Reason           string             `json:"reason_code,omitempty"`
	Result           string             `json:"result,omitempty"`
	Value            uint64             `json:"value,omitempty"`
	Number           float64            `json:"number,omitempty"`
	EnqueueID        uint64             `json:"enqueue_id,omitempty"`
	QueueDepth       QueueDepth         `json:"queue_depth,omitzero"`
	PublisherContext *PublisherEvidence `json:"publisher_context,omitempty"`
	WakeID           uint64             `json:"wake_id,omitempty"`
	WakeState        string             `json:"wake_state,omitempty"`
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
var batchEnabled = os.Getenv("PHEROMONE_PERF_BATCH") == "1"
var output = os.Getenv("PHEROMONE_PERF_FILE")
var buffer = newRecorder()
var processID atomic.Pointer[string]

// SetProcessID 设置跟踪记录中的进程标识。
// 参数：id 为当前记录或对象的标识。
func SetProcessID(id string) {
	if buffer != nil && id != "" {
		processID.Store(&id)
	}
}

// newRecorder 创建并配置跟踪记录器。
// 返回：指向 recorder 的引用。
func newRecorder() *recorder {
	if output == "" || (mode != "1" && mode != "main" && mode != "detail") {
		return nil
	}
	capacity, err := strconv.Atoi(os.Getenv("PHEROMONE_PERF_CAPACITY"))
	if err != nil || capacity < 1 {
		capacity = 131072
	}
	return &recorder{records: make([]Record, capacity)}
}

// Enabled 检查是否启用性能跟踪。
// 返回：启用跟踪记录时为 true。
func Enabled() bool { return buffer != nil }

// Detailed 检查是否记录细分阶段。
// 返回：启用细分跟踪记录时为 true。
func Detailed() bool { return buffer != nil && mode == "detail" }

// MainOnly selects the minimal T01–T25 capture. Mode "1" retains the
// historical auxiliary observations for existing reports.
func MainOnly() bool { return mode == "main" }

// CaptureStage checks the recording policy before reading the clock.
// The shared mapping attachment is retained as deployment provenance,
// not as a timed auxiliary observation.
func CaptureStage(stage string) bool {
	if buffer == nil {
		return false
	}
	if !MainOnly() {
		return true
	}
	if stage == "queue.shared.attached" {
		return true
	}
	if len(stage) != 3 || stage[0] != 'T' || stage[1] < '0' || stage[1] > '9' || stage[2] < '0' || stage[2] > '9' {
		return false
	}
	n := int(stage[1]-'0')*10 + int(stage[2]-'0')
	return n >= 1 && n <= 25
}

// AuxiliaryNow captures a timestamp only for legacy or detail diagnostics.
func AuxiliaryNow() uint64 {
	if MainOnly() {
		return 0
	}
	return Now()
}

// Now 取得当前跟踪时间戳。
// 返回：该操作所述的数值。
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

// Mark 写入一个常规跟踪阶段。
// 参数：stage 为待记录或读取的跟踪阶段名称；r 为Record 值。
func Mark(stage string, r Record) {
	if CaptureStage(stage) {
		Save(Now(), stage, r)
	}
}

// Detail 写入一个细粒度跟踪阶段。
// 参数：stage 为待记录或读取的跟踪阶段名称；r 为Record 值。
func Detail(stage string, r Record) {
	if Detailed() {
		Mark(stage, r)
	}
}

// Save 保存跟踪记录。
// 参数：at 为预期触发时刻；stage 为待记录或读取的跟踪阶段名称；r 为Record 值。
func Save(at uint64, stage string, r Record) {
	if at == 0 || !CaptureStage(stage) || buffer.stopped.Load() {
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

// Stamp holds a previously captured boundary; batching never moves that boundary.
type Stamp struct {
	At    uint64
	Stage string
}

// SaveBatch reserves consecutive slots once for several observations of the
// same record. Zero timestamps are skipped exactly as in Save. The old
// individual path remains available for matched benchmark comparisons.
func SaveBatch(r Record, stamps ...Stamp) {
	if buffer == nil || buffer.stopped.Load() {
		return
	}
	if !batchEnabled {
		for _, s := range stamps {
			Save(s.At, s.Stage, r)
		}
		return
	}
	var count uint64
	for _, s := range stamps {
		if s.At != 0 && CaptureStage(s.Stage) {
			count++
		}
	}
	if count == 0 {
		return
	}
	buffer.active.Add(1)
	if !buffer.stopped.Load() {
		index := buffer.next.Add(count) - count
		for _, s := range stamps {
			if s.At == 0 || !CaptureStage(s.Stage) {
				continue
			}
			if index < uint64(len(buffer.records)) {
				r.At, r.Stage = s.At, s.Stage
				buffer.records[index] = r
			}
			index++
		}
	}
	buffer.active.Add(-1)
}

// Task 构造带任务上下文的跟踪记录。
// 参数：t 为测试上下文，用于断言及清理。
// 返回：从本地任务调用提取的跟踪记录。
func Task(t contract.TaskInvocation) Record {
	return Record{TaskID: t.TaskID, Session: t.SessionID, Data: t.DataAddr, App: t.AppName, Func: t.FuncName, SO: t.SOName}
}

// Forward 构造带转发上下文的跟踪记录。
// 参数：t 为测试上下文，用于断言及清理。
// 返回：从转发任务中提取的跟踪记录。
func Forward(t contract.ForwardTask) Record {
	return Record{TaskID: t.TaskID, Session: t.SessionID, Data: t.DataAddr, App: t.AppName, Func: t.FuncName, SO: t.SOName}
}

// Event 构造通用事件跟踪记录。
// 参数：e 为待匹配的就绪事件，含应用、桶、键、会话和数据地址。
// 返回：从数据就绪事件提取的跟踪记录。
func Event(e contract.DataReadyEvent) Record {
	return Record{Session: e.SessionID, Data: e.DataAddr, App: e.AppName, Result: e.Bucket}
}

type scopeKey struct{}

// ScopeKey identifies an optional in-process Resource Probe context value.
var ScopeKey scopeKey

// Flush is called at process shutdown. The active-writer count establishes
// visibility before export and handles late diagnostic goroutines without locks.
// Flush 将缓存记录刷入跟踪输出。
// 返回：err 为当前操作返回的错误。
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
		Stage       string `json:"stage"`
		PID         int    `json:"pid"`
		Role        string `json:"process_role"`
		ProcessID   string `json:"process_id"`
		GOMAXPROCS  int    `json:"gomaxprocs"`
		Clock       string `json:"clock"`
		Mode        string `json:"mode"`
		Count       uint64 `json:"recorded"`
		Dropped     uint64 `json:"dropped"`
		ClockErrors uint64 `json:"clock_errors"`
	}{"meta", pid, role, id, runtime.GOMAXPROCS(0), "CLOCK_MONOTONIC_RAW", mode, n, count - n, buffer.failed.Load()}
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

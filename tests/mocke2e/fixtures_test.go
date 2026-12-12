//go:build linux

package mocke2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/wiring"
)

type poolAttempt struct {
	task   api.TaskInvocation
	result api.EnqueueResult
}

type execution struct {
	task  api.TaskInvocation
	bytes string
	err   error
}

type fakePool struct {
	mu       sync.Mutex
	script   map[string][]api.EnqueueResult
	calls    map[string]int
	attempts []poolAttempt
	queue    chan api.TaskInvocation
	output   chan execution
	worker   sync.WaitGroup
	execute  map[[2]string]func(api.TaskInvocation) (string, error)
}

var _ api.TaskPool = (*fakePool)(nil)

// newPool 建立有界模拟业务任务池。
// 参数：capacity 为允许容纳的最大条目数；outputs 为该操作所述的数值。
// 返回：指向 fakePool 的引用。
func newPool(capacity, outputs int) *fakePool {
	return &fakePool{
		queue: make(chan api.TaskInvocation, capacity), output: make(chan execution, outputs),
		calls: make(map[string]int), script: make(map[string][]api.EnqueueResult),
		execute: make(map[[2]string]func(api.TaskInvocation) (string, error)),
	}
}

// TryEnqueue 尝试受理测试任务。
// 参数：task 为待处理的任务调用。
// 返回：api.EnqueueResult 值。
func (p *fakePool) TryEnqueue(task api.TaskInvocation) api.EnqueueResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := task.FuncName
	attempt := p.calls[id]
	p.calls[id]++
	result := api.EnqueueAccepted
	if attempt < len(p.script[id]) {
		result = p.script[id][attempt]
	}
	if result == api.EnqueueAccepted {
		select {
		case p.queue <- task:
		default:
			result = api.EnqueueNoCapacity
		}
	}
	p.attempts = append(p.attempts, poolAttempt{task, result})
	return result
}

// start 启动池的工作协程。
func (p *fakePool) start() {
	p.worker.Add(1)
	go func() {
		defer p.worker.Done()
		for task := range p.queue {
			f := p.execute[[2]string{task.SOName, task.FuncName}]
			if f == nil {
				p.output <- execution{task: task, err: errors.New("unknown SO/function")}
				continue
			}
			bytes, err := f(task)
			p.output <- execution{task, bytes, err}
		}
	}()
}

// close 停止模拟池并等待协程结束。
func (p *fakePool) close() {
	close(p.queue)
	p.worker.Wait()
}

// audit 取得池的任务审计记录。
// 返回：一组 poolAttempt。
func (p *fakePool) audit() []poolAttempt {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.attempts)
}

type mockSDK struct {
	mu        sync.Mutex
	next      uint64
	committed map[api.DataReadyEvent]api.DataReadyEvent
	objects   map[string]string
	events    map[string]api.DataReadyEvent
}

// commit 将批次提交到测试 SDK 并触发通知。
// 参数：event 为待处理的事件；source 为来源对象或生产者；data 为当前解析或处理的输入数据。
// 返回：api.DataReadyEvent 值；操作失败原因，成功时为 nil。
func (s *mockSDK) commit(event api.DataReadyEvent, source api.FunctionIdentity, data string) (api.DataReadyEvent, error) {
	s.mu.Lock()
	a, seen := s.committed[event]
	if seen {
		if s.objects[a.DataAddr] != data {
			s.mu.Unlock()
			return api.DataReadyEvent{}, errors.New("attempt to overwrite immutable object")
		}
	} else {
		s.next++
		addr := fmt.Sprintf("mock://datasdk/object-%08d", s.next)
		a = event
		a.DataAddr = addr
		s.objects[addr] = data
		s.events[addr] = a
		s.committed[event] = a
	}
	s.mu.Unlock()
	return a, api.EventTriggerNotify(a, source)
}

// close 释放测试 SDK 持有的批次资源。
// 参数：t 为测试上下文，用于断言及清理。
func (s *mockSDK) close(t *testing.T) {
	s.mu.Lock()
	clear(s.objects)
	clear(s.events)
	clear(s.committed)
	s.mu.Unlock()
}

// readObject resolves only tokens issued by this test Data SDK instance.
// readObject 按令牌读取测试数据对象。
// 参数：addr 为用于定位对象或服务的地址。
// 返回：该操作生成或使用的文本；操作失败原因，成功时为 nil。
func (s *mockSDK) readObject(addr string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[addr]
	if !ok {
		return "", errors.New("unknown mock DataAddr token")
	}
	return data, nil
}

// batchEvent 由批次构造数据就绪事件。
// 参数：addr 为用于定位对象或服务的地址。
// 返回：api.DataReadyEvent 值。
func (s *mockSDK) batchEvent(addr string) api.DataReadyEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.events[addr]
}

// logicalInput 提取用于比较的逻辑输入。
// 参数：task 为待处理的任务调用。
// 返回：该操作生成或使用的文本；操作失败原因，成功时为 nil。
func (s *mockSDK) logicalInput(task api.TaskInvocation) (string, error) {
	return s.readObject(task.DataAddr)
}

// sameTaskIgnoringID 忽略任务标识比较任务内容。
// 参数：got 为测试实际值；want 为测试期望值。
// 返回：是否成功、命中或满足该函数所述条件。
func sameTaskIgnoringID(got, want api.TaskInvocation) bool {
	if got.TaskID == "" {
		return false
	}
	got.TaskID = ""
	want.TaskID = ""
	return got == want
}

type probeStep struct {
	s resource.Snapshot
	e error
}

var (
	enough       = probeStep{s: resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 16 * config.MiB}}
	lowCPU       = probeStep{s: resource.Snapshot{CPUAvailable: 0.5, MemoryAvailable: 16 * config.MiB}}
	lowMem       = probeStep{s: resource.Snapshot{CPUAvailable: 8, MemoryAvailable: config.MiB / 2}}
	probeRead    = probeStep{e: resource.ReadFailure(errors.New("fixture cannot read resource file"))}
	probeParse   = probeStep{e: resource.ParseFailure(errors.New("fixture malformed sample"))}
	probeCompute = probeStep{e: resource.ComputeFailure(errors.New("fixture accounting counter moved backward"))}
)

type probeScript struct {
	mu     sync.Mutex
	steps  map[string][]probeStep
	calls  map[string]int
	onRead func(string, int)
}

// Read 提供测试场景配置的资源快照。
// 参数：ctx 为控制等待、取消和截止时间的上下文；domain 为决定资源采样范围的配置域；fn 为api.FunctionInfo 值。
// 返回：resource.Snapshot 值；操作失败原因，成功时为 nil。
func (p *probeScript) Read(ctx context.Context, domain config.Domain, fn api.FunctionInfo) (resource.Snapshot, error) {
	id := fn.FuncName
	p.mu.Lock()
	i := p.calls[id]
	p.calls[id]++
	seq := p.steps[id]
	p.mu.Unlock()
	if p.onRead != nil {
		p.onRead(id, i)
	}
	if len(seq) == 0 {
		return enough.s, nil
	}
	step := seq[min(i, len(seq)-1)]
	return step.s, step.e
}

// count 统计资源读取次数。
// 参数：id 为当前记录或对象的标识。
// 返回：该操作所述的数值。
func (p *probeScript) count(id string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[id]
}

type logSink struct {
	mu   sync.Mutex
	seen []map[string]any
	wake chan struct{}
}

// Write 保存测试日志输出。
// 参数：body 为待解析或发送的消息正文。
// 返回：该操作所述的数值；操作失败原因，成功时为 nil。
func (l *logSink) Write(body []byte) (int, error) {
	var rec map[string]any
	if err := json.Unmarshal(body, &rec); err != nil {
		return 0, err
	}
	l.mu.Lock()
	l.seen = append(l.seen, rec)
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return len(body), nil
}

// await 等待符合预期的日志出现。
// 参数：t 为测试上下文，用于断言及清理；message 为用于诊断的文字说明；target 为本次操作的目标；occurrence 为该操作所述的数值。
// 返回：map[string]any 值。
func (l *logSink) await(t *testing.T, message, target string, occurrence int) map[string]any {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		l.mu.Lock()
		n := 0
		for _, rec := range l.seen {
			if rec["msg"] == message && rec["func_name"] == target {
				n++
				if n == occurrence {
					l.mu.Unlock()
					return rec
				}
			}
		}
		l.mu.Unlock()
		select {
		case <-l.wake:
		case <-timeout.C:
			t.Fatalf("no log %q for %q (#%d)", message, target, occurrence)
		}
	}
}

type harness struct {
	t                 *testing.T
	p                 *fakePool
	sdk               mockSDK
	probe             *probeScript
	log               *logSink
	r                 *engine.Runtime
	allowBackpressure bool
}

// setup 构造模拟端到端测试环境。
// 参数：t 为测试上下文，用于断言及清理；queue 为该操作所述的数值。
// 返回：指向 harness 的引用。
func setup(t *testing.T, queue int) *harness {
	t.Helper()
	h := &harness{t: t, p: newPool(queue, queue+16),
		sdk:   mockSDK{committed: make(map[api.DataReadyEvent]api.DataReadyEvent), objects: make(map[string]string), events: make(map[string]api.DataReadyEvent)},
		probe: &probeScript{steps: make(map[string][]probeStep), calls: make(map[string]int)},
		log:   &logSink{wake: make(chan struct{}, 1)},
	}
	h.r = engine.New(engine.Dependencies{Pool: h.p, Probe: h.probe,
		Logger: slog.New(slog.NewJSONHandler(h.log, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	if err := wiring.Install(h.r); err != nil {
		t.Fatal(err)
	}
	for _, id := range [][2]string{{"first.so", "A"}, {"second.so", "B"}, {"second.so", "C"}, {"other.so", "A"}} {
		h.p.execute[id] = func(task api.TaskInvocation) (string, error) {
			in, err := h.sdk.logicalInput(task)
			return id[1] + "[" + in + "]", err
		}
	}
	t.Cleanup(func() {
		h.closeRuntime()
		h.p.close()
		h.sdk.close(t)
	})
	return h
}

// closeRuntime 关闭测试运行时。
func (h *harness) closeRuntime() {
	h.r.Close()
}

// appBody 生成场景所需的应用配置内容。
// 参数：t 为测试上下文，用于断言及清理。
// 返回：该操作生成或使用的文本。
func appBody(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("testdata/app.json")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// put 提交一批测试数据。
// 参数：t 为测试上下文，用于断言及清理；body 为待解析或发送的消息正文。
// 返回：该操作生成或使用的文本。
func put(t *testing.T, body string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "app.json")
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

// init 注册测试应用。
// 参数：changes 为按调用顺序提供的一组 string。
// 返回：该操作生成或使用的文本。
func (h *harness) init(changes ...string) string {
	h.t.Helper()
	body := appBody(h.t)
	body = strings.NewReplacer(changes...).Replace(body)
	path := put(h.t, body)
	checkCode(h.t, api.TriggerInit(path), 0)
	return path
}

// checkCode 断言指定状态码。
// 参数：t 为测试上下文，用于断言及清理；err 为当前操作返回的错误；code 为机器可读的错误状态码。
func checkCode(t *testing.T, err error, code api.StatusCode) {
	t.Helper()
	if code == 0 && err == nil {
		return
	}
	var e *api.APIError
	if code == 0 || !errors.As(err, &e) || e.StatusCode != code || e.Msg == "" {
		t.Fatalf("want code=%d got %v", code, err)
	}
}

// send 发送测试通知。
// 参数：bucket 为桶的索引或名称；key 为用于匹配或索引数据的键；source 为来源对象或生产者；data 为当前解析或处理的输入数据。
// 返回：api.DataReadyEvent 值。
func (h *harness) send(bucket, key string, source api.FunctionIdentity, data string) api.DataReadyEvent {
	h.t.Helper()
	a, err := h.sdk.commit(api.DataReadyEvent{AppName: "e2e", Bucket: bucket, Key: key, SessionID: "s1"}, source, data)
	checkCode(h.t, err, 0)
	return a
}

// expect 校验调度任务符合场景预期。
// 参数：target 为本次操作的目标；a 为api.DataReadyEvent 值；bytes 为待写入的对象字节。
func (h *harness) expect(target string, a api.DataReadyEvent, bytes string) {
	h.t.Helper()
	select {
	case result := <-h.p.output:
		expectedSO := map[string]string{"A": "first.so", "B": "second.so", "C": "second.so"}[target]
		want := api.TaskInvocation{AppName: a.AppName, SOName: expectedSO, FuncName: target, SessionID: a.SessionID, DataAddr: a.DataAddr}
		if result.err != nil || result.bytes != bytes || !sameTaskIgnoringID(result.task, want) {
			h.t.Fatalf("output want %+v/%q, got %+v", want, bytes, result)
		}
	case <-time.After(5 * time.Second):
		h.t.Fatalf("no asynchronous output for %s", target)
	}
}

// count 统计当前测试任务数。
// 参数：target 为本次操作的目标；calls 为该操作所述的数值；accepted 为该操作所述的数值。
func (h *harness) count(target string, calls, accepted int) {
	h.t.Helper()
	gotCalls, gotAccepted := 0, 0
	for _, a := range h.p.audit() {
		if a.task.FuncName == target {
			gotCalls++
			if a.result == api.EnqueueAccepted {
				gotAccepted++
			}
		}
	}
	if gotCalls != calls || gotAccepted != accepted {
		h.t.Fatalf("%s attempts=%d accepted=%d, want %d/%d", target, gotCalls, gotAccepted, calls, accepted)
	}
}

// checkFinalCount 检查最终提交数量。
func (h *harness) checkFinalCount() {
	h.t.Helper()
	if n := len(h.p.output); n != 0 {
		h.t.Fatalf("unexpected %d extra executions", n)
	}
}

// scenarioID 生成用于隔离测试场景的标识。
// 参数：n 为该操作所述的数值；variant 为该操作生成或使用的文本。
// 返回：该操作生成或使用的文本。
func scenarioID(n int, variant string) string {
	return fmt.Sprintf("MOCK-E2E-%02d%s", n, variant)
}

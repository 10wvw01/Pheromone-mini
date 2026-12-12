//go:build linux

package mocke2e

import (
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/resource"
)

type scenario struct {
	id  string
	run func(*testing.T)
}

// scenarios 列出模拟验收场景。
// 返回：一组 scenario。
func scenarios() []scenario {
	var cases []scenario
	add := func(n int, variant string, run func(*testing.T)) {
		cases = append(cases, scenario{scenarioID(n, variant), run})
	}
	add(1, "", func(t *testing.T) { pipeline(t, false) })
	add(2, "", byName)
	add(3, "", func(t *testing.T) { pipeline(t, true) })
	add(4, "/trigger", func(t *testing.T) { fanOut(t, false) })
	add(4, "/direct", func(t *testing.T) { fanOut(t, true) })
	add(5, "", directBatches)
	for _, data := range []struct {
		id                     int
		name, expected, reason string
		failure                probeStep
	}{
		{6, "cpu", "RESOURCE_INSUFFICIENT", "", lowCPU},
		{6, "memory", "RESOURCE_INSUFFICIENT", "", lowMem},
		{7, "read", "RESOURCE_PROBE_FAILED", "read", probeRead},
		{7, "parse", "RESOURCE_PROBE_FAILED", "parse", probeParse},
		{8, "compute", "RESOURCE_PROBE_FAILED", "calculation", probeCompute},
	} {
		add(data.id, "/"+data.name, func(t *testing.T) {
			resourceRejection(t, data.failure, data.expected, data.reason)
		})
	}
	add(9, "/capacity", capacityRejection)
	add(14, "", terminalFailures)
	add(15, "", ownedMetadata)
	for _, c := range []struct{ events, workers int }{{100, 1}, {100, 8}, {100, 32}, {1000, 1}, {1000, 8}, {1000, 32}} {
		add(16, fmt.Sprintf("/%d_events_%d_workers", c.events, c.workers), func(t *testing.T) { concurrent(t, c.events, c.workers) })
	}
	add(16, "/bounded_queue", concurrentBoundedPool)
	add(17, "", errorCodes)
	add(18, "", cleanup)
	add(19, "", multiApp)
	add(20, "", repeatedEvent)
	for _, dimension := range []string{"gpu", "disk", "network", "telemetry"} {
		cases = append(cases, scenario{"TEST-RTE-31/" + dimension, func(t *testing.T) {
			optionalResources(t, dimension)
		}})
	}
	return cases
}

// TestMockAcceptance 启动模拟端到端验收测试。
// 参数：t 为测试上下文，用于断言及清理。
func TestMockAcceptance(t *testing.T) {
	runMockScenarios(t, scenarios())
}

// runMockScenarios 按配置运行模拟场景集合。
// 参数：t 为测试上下文，用于断言及清理；cases 为一组 scenario。
func runMockScenarios(t *testing.T, cases []scenario) {
	t.Helper()
	for _, s := range cases {
		t.Run(s.id, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMockChild$", "-test.v", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), "PHEROMONE_MOCK_SCENARIO="+s.id)
			body, err := cmd.CombinedOutput()
			if err != nil || !strings.Contains(string(body), "EXECUTED "+s.id+"\n") {
				t.Fatalf("scenario %s failed: %v\n%s", s.id, err, body)
			}
			t.Logf("%s", body)
		})
	}
}

// TestMockChild 在测试子进程中运行所选场景。
// 参数：t 为测试上下文，用于断言及清理。
func TestMockChild(t *testing.T) {
	id := os.Getenv("PHEROMONE_MOCK_SCENARIO")
	if id == "" {
		t.Skip("subprocess entry for the Mock acceptance suites")
	}
	for _, s := range slices.Concat(scenarios(), complexScenarios(), routingScenarios()) {
		if s.id == id {
			s.run(t)
			t.Log("EXECUTED " + id)
			return
		}
	}
	t.Fatalf("unknown Mock scenario %q", id)
}

// TestFakePoolSelfCheck 检查模拟池本身的行为。
// 参数：t 为测试上下文，用于断言及清理。
func TestFakePoolSelfCheck(t *testing.T) {
	const capacity = 8
	p := newPool(capacity, capacity)
	p.execute[[2]string{"lib.so", "A"}] = func(task api.TaskInvocation) (string, error) { return task.SessionID, nil }
	p.script["rejected"] = []api.EnqueueResult{api.EnqueueError, api.EnqueueNoCapacity}
	for _, result := range p.script["rejected"] {
		if p.TryEnqueue(api.TaskInvocation{FuncName: "rejected"}) != result {
			t.Fatal("wrong scripted refusal")
		}
	}
	var workers sync.WaitGroup
	start := make(chan struct{})
	workers.Add(32)
	for i := range 32 {
		go func() {
			defer workers.Done()
			<-start
			task := api.TaskInvocation{SOName: "lib.so", FuncName: "A", SessionID: fmt.Sprint(i)}
			p.TryEnqueue(task)
			task.SessionID = "overwritten"
		}()
	}
	close(start)
	workers.Wait()
	if len(p.queue) != capacity || len(p.output) != 0 {
		t.Fatal("atomic capacity, rejection or async boundary broken")
	}
	p.start()
	p.close()
	seen := make(map[string]bool)
	for range capacity {
		out := <-p.output
		if out.err != nil || out.bytes == "overwritten" || out.bytes == "" || seen[out.bytes] {
			t.Fatalf("bad copy/execution: %+v", out)
		}
		seen[out.bytes] = true
	}
	if len(p.output) != 0 {
		t.Fatal("refused or duplicate work reached the consumer")
	}
}

// pipeline 验证流水线触发和数据传递。
// 参数：t 为测试上下文，用于断言及清理；startWorkerEarly 为是否成功、命中或满足该函数所述条件。
func pipeline(t *testing.T, startWorkerEarly bool) {
	h := setup(t, 8)
	h.init()
	out := api.DataReadyEvent{AppName: "e2e", Bucket: "output", Key: "mid", SessionID: "s1"}
	h.p.execute[[2]string{"first.so", "A"}] = func(task api.TaskInvocation) (string, error) {
		in, err := h.sdk.logicalInput(task)
		if err != nil {
			return "", err
		}
		value := "upper:" + strings.ToUpper(in)
		_, err = h.sdk.commit(out, api.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName}, value)
		return value, err
	}
	if startWorkerEarly {
		h.p.start()
	}
	a := h.send("input", "seed", api.FunctionIdentity{}, "abc")
	if !startWorkerEarly {
		if len(h.p.output) != 0 {
			t.Fatal("work executed synchronously")
		}
		h.p.start()
	}
	h.expect("A", a, "upper:ABC")
	h.expect("B", h.sdk.committed[out], "B[upper:ABC]")
	h.count("A", 1, 1)
	h.count("B", 1, 1)
	h.count("C", 0, 0)
	h.checkFinalCount()
	t.Log("final bytes=B[upper:ABC]; A=1, B=1, suppressed C=0")
}

// byName 验证按名称路由。
// 参数：t 为测试上下文，用于断言及清理。
func byName(t *testing.T) {
	h := setup(t, 8)
	h.init()
	h.p.start()
	h.send("named", "Ready", api.FunctionIdentity{}, "negative")
	h.count("A", 0, 0)
	a := h.send("named", "ready", api.FunctionIdentity{}, "ignored")
	h.expect("A", a, "A[ignored]")
	h.count("A", 1, 1)
}

// fanOut 验证扇出产生多条调用。
// 参数：t 为测试上下文，用于断言及清理；direct 为是否成功、命中或满足该函数所述条件。
func fanOut(t *testing.T, direct bool) {
	h := setup(t, 8)
	if direct {
		h.init("\"tgt_functions\":[\"B\"]", "\"tgt_functions\":[\"B\",\"C\"]")
	} else {
		h.init()
	}
	h.p.start()
	if direct {
		event := api.DataReadyEvent{AppName: "e2e", Bucket: "fan", Key: "k", SessionID: "s1"}
		event.DataAddr = "mock://data/scenario"
		for _, source := range []api.FunctionIdentity{
			{SOName: "second.so", FuncName: "A"},
			{FuncName: "A"},
			{SOName: "first.so"},
		} {
			checkCode(t, api.EventTriggerNotify(event, source), api.ErrInvalidArgument)
		}
		a := h.send("fan", "k", api.FunctionIdentity{AppName: "e2e", SOName: "first.so", FuncName: "A"}, "v")
		h.expect("B", a, "B[v]")
		h.expect("C", a, "C[v]")
		h.count("A", 0, 0)
	} else {
		a := h.send("fan", "k", api.FunctionIdentity{}, "v")
		h.expect("A", a, "A[v]")
		h.expect("B", a, "B[v]")
		h.count("C", 0, 0)
	}
	attempts := h.p.audit()
	if len(attempts) != 2 || attempts[0].task.DataAddr != attempts[1].task.DataAddr {
		t.Fatal("fan-out lost shared batch address or wrong task count")
	}
	h.checkFinalCount()
}

// directBatches 验证直接批次触发。
// 参数：t 为测试上下文，用于断言及清理。
func directBatches(t *testing.T) {
	h := setup(t, 8)
	extra := `{"type":"DIRECT","src_functions":["C"],"tgt_functions":["A"]},
		{"type":"DIRECT","src_functions":["C"],"tgt_functions":["B"]},
		{"type":"DIRECT","src_functions":["B"],"tgt_functions":["A"]},`
	h.init("\"dependencies\": [", "\"dependencies\": ["+extra)
	h.p.start()
	a := h.send("fan", "key", api.FunctionIdentity{AppName: "e2e", SOName: "second.so", FuncName: "C"}, "value")
	h.expect("A", a, "A[value]")
	h.expect("B", a, "B[value]")
	a = h.send("fan", "k1", api.FunctionIdentity{AppName: "e2e", SOName: "first.so", FuncName: "A"}, "v1")
	h.expect("B", a, "B[v1]")
	a = h.send("fan", "k2", api.FunctionIdentity{AppName: "e2e", SOName: "second.so", FuncName: "B"}, "v2")
	h.expect("A", a, "A[v2]")
	h.count("A", 2, 2)
	h.count("B", 2, 2)
	h.count("C", 0, 0)
}

// resourceRejection 验证资源不足时拒绝任务。
// 参数：t 为测试上下文，用于断言及清理；failure 为probeStep 值；message 为用于诊断的文字说明；reason 为记录操作原因的说明。
func resourceRejection(t *testing.T, failure probeStep, message, reason string) {
	h := setup(t, 8)
	h.probe.steps["A"] = []probeStep{failure, enough}
	h.init()
	_, err := h.sdk.commit(api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: "k", SessionID: "s1"}, api.FunctionIdentity{}, "x")
	checkCode(t, err, api.ErrNodeNotReady)
	first := h.log.await(t, message, "A", 1)
	if reason != "" && first["probe_failure_reason"] != reason {
		t.Fatalf("bad resource log: %+v", first)
	}
	h.count("A", 0, 0)
	h.p.start()
	next := h.send("input", "next", api.FunctionIdentity{}, "fresh")
	h.expect("A", next, "A[fresh]")
	if h.probe.count("A") != 2 {
		t.Fatal("new notification did not trigger fresh resource check")
	}
}

// capacityRejection 验证池容量不足时拒绝任务。
// 参数：t 为测试上下文，用于断言及清理。
func capacityRejection(t *testing.T) {
	h := setup(t, 1)
	h.init()
	first := h.send("input", "first", api.FunctionIdentity{}, "x")
	_, err := h.sdk.commit(api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: "second", SessionID: "s1"}, api.FunctionIdentity{}, "y")
	checkCode(t, err, api.ErrNodeNotReady)
	h.count("A", 2, 1)
	h.log.await(t, "POOL_NO_CAPACITY", "A", 1)
	h.p.start()
	h.expect("A", first, "A[x]")
}

// terminalFailures 验证终态错误处理。
// 参数：t 为测试上下文，用于断言及清理。
func terminalFailures(t *testing.T) {
	h := setup(t, 8)
	h.p.script["B"] = []api.EnqueueResult{api.EnqueueError}
	h.init()
	h.p.start()
	h.send("fan", "kept", api.FunctionIdentity{}, "x")
	h.log.await(t, "POOL_ERROR", "B", 1)
	h.count("B", 1, 0)
}

// ownedMetadata 验证运行时接管的任务元数据。
// 参数：t 为测试上下文，用于断言及清理。
func ownedMetadata(t *testing.T) {
	h := setup(t, 8)
	h.init()
	key := strings.Repeat("m", 1024)
	ev := api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: key, SessionID: "s1"}
	a, err := h.sdk.commit(ev, api.FunctionIdentity{}, "x")
	checkCode(t, err, 0)
	ev, key = api.DataReadyEvent{}, ""
	runtime.KeepAlive(ev)
	runtime.KeepAlive(key)
	runtime.GC()
	h.p.start()
	h.expect("A", a, "A[x]")
	if value, err := h.sdk.readObject(a.DataAddr); err != nil || value != "x" {
		t.Fatal("borrowed bytes changed")
	}
	h.count("A", 1, 1)
}

// concurrent 验证并发提交通知。
// 参数：t 为测试上下文，用于断言及清理；n 为该操作所述的数值；workers 为要启动的工作协程数。
func concurrent(t *testing.T, n, workers int) {
	h := setup(t, n*2)
	h.init()
	h.p.start()
	var wg sync.WaitGroup
	var sendErr = make(chan error, n)
	start := make(chan struct{})
	wg.Add(workers)
	for worker := range workers {
		go func() {
			defer wg.Done()
			<-start
			for i := worker; i < n; i += workers {
				ev := api.DataReadyEvent{AppName: "e2e", Bucket: "fan", SessionID: fmt.Sprintf("s%d", i%7), Key: fmt.Sprint(i)}
				_, err := h.sdk.commit(ev, api.FunctionIdentity{}, "data-"+ev.Key)
				if err != nil {
					sendErr <- err
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(sendErr)
	for err := range sendErr {
		t.Fatal(err)
	}
	got := make(map[[2]string]bool, n*2)
	watchdog := time.NewTimer(5 * time.Second)
	defer watchdog.Stop()
	for range n * 2 {
		select {
		case e := <-h.p.output:
			id := e.task.FuncName
			if e.task.AppName != "e2e" || (id != "A" && id != "B") || e.err != nil {
				t.Fatalf("wrong target or descriptor: %+v", e)
			}
			arg := h.sdk.batchEvent(e.task.DataAddr)
			pair := [2]string{id, arg.Key}
			ev := api.DataReadyEvent{AppName: "e2e", Bucket: arg.Bucket, SessionID: arg.SessionID, Key: arg.Key}
			if e.task.SessionID != arg.SessionID || got[pair] || h.sdk.committed[ev] != arg || e.bytes != id+"[data-"+arg.Key+"]" {
				t.Fatalf("wrong address, bytes or duplicate execution: %+v", e)
			}
			got[pair] = true
		case <-watchdog.C:
			t.Fatalf("ran %d of %d expected executions", len(got), n*2)
		}
	}
	h.count("A", n, n)
	h.count("B", n, n)
	h.checkFinalCount()
	t.Logf("source events=%d senders=%d executions=%d; distinct target/event pairs", n, workers, n*2)
}

// concurrentBoundedPool 验证并发提交时有界池的行为。
// 参数：t 为测试上下文，用于断言及清理。
func concurrentBoundedPool(t *testing.T) {
	const capacity, senders = 8, 32
	h := setup(t, capacity)
	h.init()
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, senders)
	wg.Add(senders)
	for i := range senders {
		go func() {
			defer wg.Done()
			<-start
			event := api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: fmt.Sprint(i), SessionID: "s1"}
			_, err := h.sdk.commit(event, api.FunctionIdentity{}, "data-"+event.Key)
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	refused := 0
	for err := range errs {
		if err != nil {
			checkCode(t, err, api.ErrNodeNotReady)
			refused++
		}
	}
	if refused != senders-capacity {
		t.Fatalf("backpressure count = %d", refused)
	}
	h.count("A", senders, capacity)
	h.log.await(t, "POOL_NO_CAPACITY", "A", senders-capacity)
	if h.probe.count("A") != senders {
		t.Fatal("concurrent rejection unexpectedly retried")
	}
	h.p.start()
	accepted := make(map[string]api.DataReadyEvent, capacity)
	for _, attempt := range h.p.audit() {
		if attempt.result == api.EnqueueAccepted {
			a := h.sdk.batchEvent(attempt.task.DataAddr)
			if _, duplicate := accepted[a.Key]; duplicate {
				t.Fatalf("duplicate acceptance for %s", a.Key)
			}
			accepted[a.Key] = a
		}
	}
	watchdog := time.NewTimer(5 * time.Second)
	defer watchdog.Stop()
	for range capacity {
		select {
		case result := <-h.p.output:
			if result.err != nil || result.task.AppName != "e2e" {
				t.Fatalf("bad asynchronous result: %+v", result)
			}
			arg := h.sdk.batchEvent(result.task.DataAddr)
			if result.task.SessionID != arg.SessionID || accepted[arg.Key] != arg || result.bytes != "A[data-"+arg.Key+"]" {
				t.Fatalf("duplicate or invalid execution: %+v", result)
			}
			delete(accepted, arg.Key)
		case <-watchdog.C:
			t.Fatal("accepted tasks did not finish")
		}
	}
	if len(accepted) != 0 {
		t.Fatalf("unconsumed tasks: %v", accepted)
	}
	h.checkFinalCount()
	t.Log("32 concurrent notifications to capacity 8: 8 accepted/consumed, 24 terminal rejections")
}

// errorCodes 验证错误状态码。
// 参数：t 为测试上下文，用于断言及清理。
func errorCodes(t *testing.T) {
	h := setup(t, 8)
	body := appBody(t)
	ev := api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: "k", SessionID: "s1", DataAddr: "mock://data/scenario"}
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{}), api.ErrNotInitialized)
	checkCode(t, api.TriggerInit(""), api.ErrInvalidArgument)
	checkCode(t, api.TriggerInit("missing.json"), api.ErrConfigRead)
	checkCode(t, api.TriggerInit(put(t, "[]")), api.ErrInvalidConfig)
	checkCode(t, api.TriggerInit(put(t, strings.Replace(body, `"scheduler": {}`, `"scheduler": {"unknown":true}`, 1))), api.ErrInvalidConfig)
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{}), api.ErrNotInitialized)
	path := h.init()
	checkCode(t, api.TriggerInit(put(t, body)), api.ErrInvalidConfig)
	invalid := ev
	invalid.DataAddr = ""
	checkCode(t, api.EventTriggerNotify(invalid, api.FunctionIdentity{}), api.ErrInvalidArgument)
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{AppName: "e2e", SOName: "unknown.so", FuncName: "unknown"}), api.ErrInvalidArgument)
	ev.Key = ""
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{}), api.ErrInvalidArgument)
	ev.AppName, ev.Key = "missing", "k"
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{}), api.ErrInvalidArgument)
	h.init("\"e2e\"", "\"third\"", "\"input\"", "\"in3\"", "\"named\"", "\"name3\"",
		"\"output\"", "\"out3\"", "\"fan\"", "\"fan3\"", "\"idle\"", "\"idle3\"")
	ev.AppName, ev.Bucket = "e2e", "no-trigger"
	checkCode(t, api.EventTriggerNotify(ev, api.FunctionIdentity{}), 0)
	checkCode(t, api.TriggerInit(path), api.ErrInvalidState)
	if len(h.p.audit()) != 0 {
		t.Fatal("invalid notifications submitted work")
	}
}

// cleanup 验证运行时和测试资源清理。
// 参数：t 为测试上下文，用于断言及清理。
func cleanup(t *testing.T) {
	h := setup(t, 8)
	h.init()
	a := h.send("input", "k", api.FunctionIdentity{}, "x")
	h.closeRuntime()
	checkCode(t, api.EventTriggerNotify(api.DataReadyEvent{}, api.FunctionIdentity{}), api.ErrNotInitialized)
	h.p.start()
	h.expect("A", a, "A[x]")
}

// multiApp 验证多应用之间的触发隔离。
// 参数：t 为测试上下文，用于断言及清理。
func multiApp(t *testing.T) {
	h := setup(t, 8)
	h.init()
	h.init(`"e2e"`, `"other"`, "first.so", "other.so")
	event := api.DataReadyEvent{AppName: "other", Bucket: "input", Key: "k", SessionID: "s1", DataAddr: "mock://data/scenario"}
	checkCode(t, api.EventTriggerNotify(event, api.FunctionIdentity{AppName: "e2e", SOName: "first.so", FuncName: "A"}), api.ErrInvalidArgument)
	h.p.start()
	main := h.send("input", "k", api.FunctionIdentity{}, "x")
	h.expect("A", main, "A[x]")
	event.DataAddr = ""
	batch, err := h.sdk.commit(event, api.FunctionIdentity{}, "y")
	checkCode(t, err, 0)
	select {
	case x := <-h.p.output:
		want := api.TaskInvocation{AppName: "other", SOName: "other.so", FuncName: "A", SessionID: batch.SessionID, DataAddr: batch.DataAddr}
		if x.err != nil || x.bytes != "A[y]" || !sameTaskIgnoringID(x.task, want) {
			t.Fatalf("wrong owning App: %+v", x)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no output from App 2")
	}
}

// repeatedEvent 验证重复数据就绪事件的行为。
// 参数：t 为测试上下文，用于断言及清理。
func repeatedEvent(t *testing.T) {
	h := setup(t, 8)
	h.init()
	h.p.start()
	a := h.send("input", "same", api.FunctionIdentity{AppName: "e2e", SOName: "second.so", FuncName: "B"}, "x")
	b := h.send("input", "same", api.FunctionIdentity{AppName: "e2e", SOName: "second.so", FuncName: "B"}, "x")
	if a != b {
		t.Fatal("SDK object identity changed")
	}
	h.expect("A", a, "A[x]")
	h.expect("A", a, "A[x]")
	h.count("A", 2, 2)
	h.checkFinalCount()
}

// optionalResources 验证可选资源的检查行为。
// 参数：t 为测试上下文，用于断言及清理；dimension 为资源判断使用的维度名称。
func optionalResources(t *testing.T, dimension string) {
	h := setup(t, 8)
	good := enough
	good.s.Devices = []resource.Device{{ID: "g0", FreeBytes: 8 * config.MiB, Visible: true}}
	good.s.DiskAvailable = 10 * config.MiB
	good.s.NetworkAvailable = 80
	bad := good
	switch dimension {
	case "gpu":
		bad.s.Devices = []resource.Device{{ID: "g0", FreeBytes: config.MiB, Visible: true}}
	case "disk":
		bad.s.DiskAvailable = 1
	case "network":
		bad.s.NetworkAvailable = 30
	case "telemetry":
		bad = probeRead
	}
	h.probe.steps["A"] = []probeStep{bad}

	baseRequest := `"cpu_cores":1,"memory_mb":1`
	request := baseRequest + `,"gpu":{"required":true,"memory_mb":4,"device_count":1},"disk_mb":2,"network_mbps":40`
	baseDomain := `"scheduler": {}`
	domain := `"scheduler": {"resource_probe":{"disk_path":` + strconv.Quote(t.TempDir()) +
		`,"network_interface":"eth0","network_limit_mbps":100}}`
	h.init(baseRequest, request, baseDomain, domain)
	_, err := h.sdk.commit(api.DataReadyEvent{AppName: "e2e", Bucket: "input", Key: "k", SessionID: "s1"}, api.FunctionIdentity{}, "x")
	checkCode(t, err, api.ErrNodeNotReady)
	if dimension == "telemetry" {
		out := h.log.await(t, "RESOURCE_PROBE_FAILED", "A", 1)
		if out["probe_failure_reason"] != "read" {
			t.Fatalf("wrong telemetry reason: %+v", out)
		}
	} else if out := h.log.await(t, "RESOURCE_INSUFFICIENT", "A", 1); out["dimension"] != dimension {
		t.Fatalf("wrong optional dimension: %+v", out)
	}
	h.count("A", 0, 0)
	if h.probe.count("A") != 1 {
		t.Fatal("unexpected probe after rejection")
	}
	h.checkFinalCount()
}

package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/resource"
	"triggerEngine/mockpool"
	"triggerEngine/tests/testclock"
)

type probeFunc func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error)

func (f probeFunc) Read(ctx context.Context, d config.Domain, fn contract.FunctionInfo) (resource.Snapshot, error) {
	return f(ctx, d, fn)
}

type poolFunc func(contract.TaskInvocation) contract.EnqueueResult

func (f poolFunc) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult { return f(task) }

type targetLogHandler struct {
	slog.Handler
	bound bool
}

func (h targetLogHandler) Enabled(context.Context, slog.Level) bool { return h.bound }

func (h targetLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	for _, attr := range attrs {
		if attr.Key == "func_name" {
			h.bound = true
		}
	}
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func TestNotifySharesOwnedSessionAndLogsBoundTargets(t *testing.T) {
	app, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	body := strings.ReplaceAll(string(app), "\r\n", "\n")
	path := writeConfig(t, strings.Replace(body, `"direct_processor"`+"\n", `"direct_processor", "processor"`+"\n", 1))
	var tasks []contract.TaskInvocation
	var logs bytes.Buffer
	r := engine.New(engine.Dependencies{
		Logger: slog.New(targetLogHandler{Handler: slog.NewTextHandler(&logs, nil)}),
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			tasks = append(tasks, task)
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 10, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	assertCode(t, r.Init(path), 0)
	event := contract.DataReadyEvent{AppName: "smc_demo", Bucket: "b_shared", Key: "ready", SessionID: "test-session", DataAddr: "mock://data/test"}
	source := contract.FunctionIdentity{AppName: event.AppName, SOName: "direct_source.so", FuncName: "direct_source"}
	assertCode(t, r.Notify(event, source), 0)
	if len(tasks) != 2 || tasks[0].TaskID == "" || tasks[1].TaskID == "" ||
		tasks[0].TaskID == tasks[1].TaskID || tasks[0].SessionID != event.SessionID || tasks[1].SessionID != event.SessionID {
		t.Fatalf("unexpected fan-out: %+v", tasks)
	}
	if unsafe.StringData(tasks[0].SessionID) == unsafe.StringData(event.SessionID) || unsafe.StringData(tasks[0].SessionID) != unsafe.StringData(tasks[1].SessionID) {
		t.Fatal("fan-out did not share one owned session string")
	}
	if strings.Count(logs.String(), "msg=TASK_ACCEPTED") != 2 || strings.Count(logs.String(), "source_func_name=direct_source") != 2 {
		t.Fatalf("missing accepted logs with bound attributes: %s", &logs)
	}
}

func TestRetryOwnsLogFieldsWhenInitialLogIsDisabled(t *testing.T) {
	clock := testclock.New()
	var level slog.LevelVar
	level.Set(slog.LevelError)
	var logs bytes.Buffer
	var attempts int
	accepted := make(chan contract.TaskInvocation, 1)
	r := engine.New(engine.Dependencies{
		Clock:  clock,
		Logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: &level})),
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			attempts++
			if attempts == 1 {
				return contract.EnqueueNoCapacity
			}
			accepted <- task
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 10, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	assertCode(t, r.Init(samplePath), 0)
	bucket, key, session := []byte("b_input"), []byte("ready"), []byte("test-session")
	// Model SDK strings whose backing memory is borrowed for the duration of Notify.
	borrow := func(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }
	event := contract.DataReadyEvent{AppName: "smc_demo", Bucket: borrow(bucket), Key: borrow(key),
		SessionID: borrow(session), DataAddr: "mock://data/test"}
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	clear(bucket)
	clear(key)
	clear(session)
	level.Set(slog.LevelDebug)
	waitRetryTimer(t, clock, clock.Now().Add(10*time.Millisecond))
	clock.Advance(10 * time.Millisecond)
	select {
	case task := <-accepted:
		if task.SessionID != "test-session" {
			t.Fatalf("retry used the borrowed session: %+v", task)
		}
	case <-time.After(time.Second):
		t.Fatal("task did not retry")
	}
	r.Close()
	if !strings.Contains(logs.String(), "msg=TASK_ACCEPTED") || !strings.Contains(logs.String(), "bucket=b_input") || !strings.Contains(logs.String(), "key=ready") {
		t.Fatalf("retry lost its original log fields: %s", &logs)
	}
}

func assertCode(t testing.TB, err error, want contract.StatusCode) {
	t.Helper()
	if want == 0 {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		return
	}
	var apiErr *contract.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != want || apiErr.Msg == "" {
		t.Fatalf("error=%v, expected *APIError %d", err, want)
	}
}

const samplePath = "../config/testdata/app.json"

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestInitialization(t *testing.T) {
	appBody, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	absSample, err := filepath.Abs(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan struct{})
	release := make(chan struct{})
	r := engine.New(engine.Dependencies{ReadConfig: func(path string) ([]byte, error) {
		if !filepath.IsAbs(path) {
			return nil, errors.New("relative path")
		}
		if path != absSample {
			return os.ReadFile(path)
		}
		close(read)
		<-release
		return appBody, nil
	}})
	t.Cleanup(r.Close)
	notice := contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_result", Key: "k", SessionID: "s"}
	assertCode(t, r.Notify(notice, contract.FunctionIdentity{}), contract.ErrNotInitialized)
	assertCode(t, r.Init(""), contract.ErrInvalidArgument)
	assertCode(t, r.Init("\x00"), contract.ErrInvalidArgument)
	result := make(chan error, 1)
	go func() { result <- r.Init(samplePath) }()
	<-read
	assertCode(t, r.Notify(notice, contract.FunctionIdentity{}), contract.ErrNotInitialized)
	assertCode(t, r.Init(samplePath), contract.ErrInvalidState)
	close(release)
	assertCode(t, <-result, 0)
	assertCode(t, r.Notify(notice, contract.FunctionIdentity{AppName: "smc_demo", SOName: "unknown.so", FuncName: "unknown"}), contract.ErrInvalidArgument)
	invalid := notice
	invalid.DataAddr = ""
	assertCode(t, r.Notify(invalid, contract.FunctionIdentity{}), contract.ErrInvalidArgument)
	// Invalid events must leave initialization open. Use a distinct app to avoid duplicate-name validation.
	other := strings.NewReplacer("smc_demo", "other", "b_", "x_").Replace(string(appBody))
	assertCode(t, r.Init(writeConfig(t, other)), 0)
	assertCode(t, r.Notify(notice, contract.FunctionIdentity{}), 0)
	assertCode(t, r.Init(samplePath), contract.ErrInvalidState)
}

func TestPublication(t *testing.T) {
	raw, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	var tasks []contract.TaskInvocation
	var resources []uint64
	r := engine.New(engine.Dependencies{
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			tasks = append(tasks, task)
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(_ context.Context, _ config.Domain, fn contract.FunctionInfo) (resource.Snapshot, error) {
			resources = append(resources, fn.Resource.MemoryMB)
			return resource.Snapshot{CPUAvailable: 10, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	tmp := t.TempDir()
	put := func(name, data string) string {
		t.Helper()
		file := filepath.Join(tmp, name)
		if err := os.WriteFile(file, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	assertCode(t, r.Init(filepath.Join(tmp, "absent.json")), contract.ErrConfigRead)
	assertCode(t, r.Init(put("invalid.json", string(raw)+"{}")), contract.ErrInvalidConfig)
	assertCode(t, r.Notify(contract.DataReadyEvent{}, contract.FunctionIdentity{}), contract.ErrNotInitialized)
	assertCode(t, r.Init(samplePath), 0)

	other := strings.NewReplacer("smc_demo", "other", "128", "129").Replace(string(raw))
	conflicts := []struct{ id, config string }{
		{"TEST-APP-16/enabled", strings.Replace(other, "true", "false", 1)},
		{"TEST-APP-16/retry_interval", strings.Replace(other, "10,", "11,", 1)},
		{"TEST-APP-16/max_wait", strings.Replace(other, "1000", "1001", 1)},
		{"TEST-API-13/invalid_rule", strings.Replace(other, "IMMEDIATE", "BY_TIME", 1)},
		{"TEST-API-13/duplicate_app", strings.Replace(other, `"app_name": "other"`, `"app_name": "smc_demo"`, 1)},
	}
	event := contract.DataReadyEvent{AppName: "other", Bucket: "b_input", Key: "k", SessionID: "s", DataAddr: "mock://data/test"}
	for _, tt := range conflicts {
		t.Run(tt.id, func(t *testing.T) {
			assertCode(t, r.Init(put("conflict.json", tt.config)), contract.ErrInvalidConfig)
			assertCode(t, r.Notify(event, contract.FunctionIdentity{}), contract.ErrInvalidArgument)
		})
	}
	assertCode(t, r.Init(put("other.json", other)), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{AppName: "smc_demo", SOName: "producer.so", FuncName: "producer"}), contract.ErrInvalidArgument)
	for _, app := range []string{"smc_demo", "other"} {
		event.AppName = app
		assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	}
	if len(tasks) != 2 || tasks[0].AppName != "smc_demo" || tasks[1].AppName != "other" ||
		tasks[0].SOName != "producer.so" || tasks[1].SOName != "producer.so" ||
		tasks[0].FuncName != "producer" || tasks[1].FuncName != "producer" ||
		tasks[0].DataAddr != event.DataAddr || tasks[1].DataAddr != event.DataAddr ||
		!reflect.DeepEqual(resources, []uint64{128, 129}) {
		t.Fatalf("wrong App/function routing: tasks=%+v memory=%v", tasks, resources)
	}
}

func FuzzNotify(f *testing.F) {
	for _, chain := range [][]byte{{0, 0, 0}, {1, 0, 0}, {2, 0, 2}, {3, 0, 1}, {4, 0, 0}, {5, 0, 0}, {0, 0, 2, 0, 0, 0}} {
		f.Add(chain)
	}
	f.Fuzz(func(t *testing.T, chain []byte) {
		if len(chain) > 384 {
			return
		}
		r := engine.New(engine.Dependencies{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
				if task.AppName != "smc_demo" || task.FuncName == "" || task.SOName == "" || task.SessionID == "" || task.DataAddr == "" {
					t.Fatal("invalid task descriptor")
				}
				return contract.EnqueueAccepted
			}),
			Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
				return resource.Snapshot{CPUAvailable: 10, MemoryAvailable: 1 << 30}, nil
			}),
		})
		defer r.Close()
		assertCode(t, r.Init(samplePath), 0)
		for len(chain) >= 3 {
			event := contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_input", Key: string([]byte{chain[1]}), SessionID: "s"}
			var source contract.FunctionIdentity
			var want contract.StatusCode
			switch chain[0] % 6 {
			case 1:
				event.Bucket, want = "", contract.ErrInvalidArgument
			case 2:
				event.Key, want = "", contract.ErrInvalidArgument
			case 3:
				event.SessionID, want = "", contract.ErrInvalidArgument
			case 4:
				event.DataAddr, want = "", contract.ErrInvalidArgument
			case 5:
				source, want = contract.FunctionIdentity{AppName: "smc_demo", SOName: "missing.so", FuncName: "missing"}, contract.ErrInvalidArgument
			}
			assertCode(t, r.Notify(event, source), want)
			chain = chain[3:]
		}
	})
}

func TestByNamePriorityAndImmediateFallback(t *testing.T) {
	body, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	var submitted []contract.TaskInvocation
	r := engine.New(engine.Dependencies{
		ReadConfig: func(string) ([]byte, error) { return body, nil },
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			submitted = append(submitted, task)
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	assertCode(t, r.Init("app.json"), 0)
	evt := contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_shared", SessionID: "session"}
	for _, key := range []string{"ready", "REady"} {
		submitted = nil
		evt.Key = key
		assertCode(t, r.Notify(evt, contract.FunctionIdentity{}), 0)
		if len(submitted) != 1 || submitted[0].FuncName != "processor" || submitted[0].DataAddr != evt.DataAddr {
			t.Fatalf("key %q: want one processor task, got %+v", key, submitted)
		}
	}
}

func TestCloseInFlight(t *testing.T) {
	start := make(chan struct{})
	r := engine.New(engine.Dependencies{
		Pool: poolFunc(func(contract.TaskInvocation) contract.EnqueueResult {
			t.Error("pool called after shutdown cancelled the probe")
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(ctx context.Context, _ config.Domain, _ contract.FunctionInfo) (resource.Snapshot, error) {
			close(start)
			<-ctx.Done()
			return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	assertCode(t, r.Init(samplePath), 0)
	done := make(chan error, 1)
	go func() {
		done <- r.Notify(contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_input", Key: "k", SessionID: "s"}, contract.FunctionIdentity{})
	}()
	<-start
	r.Close()
	assertCode(t, <-done, 0)
	assertCode(t, r.Notify(contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_input", Key: "k", SessionID: "s"}, contract.FunctionIdentity{}), contract.ErrNotInitialized)
}

func TestStaticContract(t *testing.T) {
	eventFields := []string{"AppName", "Bucket", "Key", "SessionID", "DataAddr"}
	taskFields := []string{"TaskID", "AppName", "FuncName", "SOName", "DataAddr", "SessionID"}
	for _, tc := range []struct {
		typ    reflect.Type
		fields []string
	}{
		{reflect.TypeFor[contract.DataReadyEvent](), eventFields},
		{reflect.TypeFor[contract.TaskInvocation](), taskFields},
		{reflect.TypeFor[contract.FunctionIdentity](), []string{"AppName", "SOName", "FuncName"}},
	} {
		if tc.typ.NumField() != len(tc.fields) {
			t.Fatalf("%v field count: %d", tc.typ, tc.typ.NumField())
		}
		for i, name := range tc.fields {
			wantType := reflect.TypeFor[string]()
			field := tc.typ.Field(i)
			if field.Name != name || field.Type != wantType {
				t.Fatalf("%v field %d: %v", tc.typ, i, field)
			}
		}
	}
	poolType := reflect.TypeFor[contract.TaskPool]()
	if poolType.NumMethod() != 1 || poolType.Method(0).Name != "TryEnqueue" ||
		poolType.Method(0).Type != reflect.TypeFor[func(contract.TaskInvocation) contract.EnqueueResult]() {
		t.Fatal("TEST-API-07: changed Pool contract")
	}
	err := contract.APIError{StatusCode: contract.ErrInvalidArgument, Msg: "diagnostic"}
	out, marshalErr := json.Marshal(err)
	if string(out) != `{"status_code":1002,"msg":"diagnostic"}` || marshalErr != nil {
		t.Fatalf("changed structured error format: %s, %v", out, marshalErr)
	}
}

func FuzzDelaySequence(f *testing.F) {
	body := strings.Replace(string(mustReadConfig(f)), `"max_wait_ms": 1000`, `"max_wait_ms": 40`, 1)
	f.Add([]byte{1, 2, 3, 4, 0})
	f.Add([]byte{4, 4, 4, 4, 0})
	f.Add([]byte{1, 1, 1, 8, 0})
	f.Add([]byte{9, 5})
	f.Fuzz(func(t *testing.T, seq []byte) {
		clock := testclock.New()
		terminal := make(chan string, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
			Level: slog.LevelDebug,
			ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
				if attr.Key == slog.MessageKey {
					switch message := attr.Value.String(); message {
					case "TASK_ACCEPTED", "TASK_DELAY_EXPIRED", "POOL_ERROR":
						select {
						case terminal <- message:
						default:
						}
					}
				}
				return attr
			},
		}))
		var choice byte
		calls, accepted, probes := 0, 0, 0
		r := engine.New(engine.Dependencies{
			Clock: clock, Logger: logger,
			ReadConfig: func(string) ([]byte, error) { return []byte(body), nil },
			Pool: poolFunc(func(contract.TaskInvocation) contract.EnqueueResult {
				calls++
				switch choice % 6 {
				case 4:
					return contract.EnqueueNoCapacity
				case 5:
					return contract.EnqueueError
				default:
					accepted++
					return contract.EnqueueAccepted
				}
			}),
			Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
				probes++
				switch choice % 6 {
				case 1:
					return resource.Snapshot{MemoryAvailable: 1 << 30}, nil
				case 2:
					return resource.Snapshot{}, resource.ParseFailure(errors.New("invalid sample"))
				case 3:
					return resource.Snapshot{CPUAvailable: math.NaN()}, nil
				}
				return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
			}),
		})
		defer r.Close()
		assertCode(t, r.Init(samplePath), 0)
		evt := contract.DataReadyEvent{AppName: "smc_demo", DataAddr: "mock://data/test", Bucket: "b_input", Key: "k", SessionID: "s"}
		first := clock.Now()
		pending := false
		for i, value := range seq {
			if i > 0 && !pending {
				break
			}
			choice = value
			beforeCalls, beforeProbes := calls, probes
			if i == 0 {
				assertCode(t, r.Notify(evt, contract.FunctionIdentity{}), 0)
			} else {
				clock.Advance(time.Duration(10+value/6) * time.Millisecond)
			}
			expired := !clock.Now().Before(first.Add(40 * time.Millisecond))
			wantProbes, wantCalls := 0, 0
			if !expired {
				wantProbes = 1
				if choice%6 == 0 || choice%6 >= 4 {
					wantCalls = 1
				}
			}
			pending = !expired && choice%6 >= 1 && choice%6 <= 4
			// Wait for the retry to register its next timer or report its final outcome.
			if pending {
				next := clock.Now().Add(10 * time.Millisecond)
				deadline := first.Add(40 * time.Millisecond)
				if deadline.Before(next) {
					next = deadline
				}
				waitRetryTimer(t, clock, next)
			} else {
				want := "TASK_ACCEPTED"
				if expired {
					want = "TASK_DELAY_EXPIRED"
				} else if choice%6 == 5 {
					want = "POOL_ERROR"
				}
				select {
				case got := <-terminal:
					if got != want || clock.Pending() != 0 {
						t.Fatalf("step %d, sequence=%x: outcome=%q, want %q with no pending timer", i, seq, got, want)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("step %d, sequence=%x: missing outcome %q", i, seq, want)
				}
			}
			if probes-beforeProbes != wantProbes || calls-beforeCalls != wantCalls || accepted > 1 {
				t.Fatalf("unexpected retry at step %d: sequence=%x probes=%d pool calls=%d accepted=%d", i, seq, probes, calls, accepted)
			}
		}
	})
}

func waitRetryTimer(t *testing.T, clock *testclock.Clock, at time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := clock.WaitTimer(ctx, at); err != nil {
		t.Fatalf("retry timer not set for %s: %v", at, err)
	}
}

func mustReadConfig(t testing.TB) []byte {
	t.Helper()
	body, err := os.ReadFile(samplePath)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestSameFunctionNameInDifferentLibraries(t *testing.T) {
	var libraries []string
	r := engine.New(engine.Dependencies{
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			libraries = append(libraries, task.SOName)
			return contract.EnqueueAccepted
		}),
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 10, MemoryAvailable: 1 << 30}, nil
		}),
	})
	t.Cleanup(r.Close)
	body := `{
		"app_name":"shared", "version":"1",
		"scheduler":{"delay_queue":{"enabled":false,"retry_interval_ms":10,"max_wait_ms":10}},
		"functions":[
			{"so_name":"first.so","func_name":"run","resource":{"cpu_cores":1,"memory_mb":1}},
			{"so_name":"second.so","func_name":"run","resource":{"cpu_cores":1,"memory_mb":1}},
			{"so_name":"fallback.so","func_name":"run","resource":{"cpu_cores":1,"memory_mb":1}}
		],
		"dependencies":[
			{"type":"DIRECT","src_functions":[{"so_name":"first.so","func_name":"run"}],
			 "tgt_functions":[{"so_name":"second.so","func_name":"run"}]},
			{"type":"DIRECT","src_functions":[{"so_name":"second.so","func_name":"run"}],
			 "tgt_functions":[{"so_name":"first.so","func_name":"run"}]}
		],
		"triggers":[{"bucket":"output","trigger_name":"fallback","primitive_type":"IMMEDIATE",
			"primitive":{"function":{"so_name":"fallback.so","func_name":"run"}}}]
	}`
	for _, ambiguous := range []string{
		strings.Replace(body, `"src_functions":[{"so_name":"first.so","func_name":"run"}]`, `"src_functions":["run"]`, 1),
		strings.Replace(body, `"tgt_functions":[{"so_name":"first.so","func_name":"run"}]`, `"tgt_functions":["run"]`, 1),
		strings.Replace(body, `"function":{"so_name":"fallback.so","func_name":"run"}`, `"function":"run"`, 1),
	} {
		assertCode(t, r.Init(writeConfig(t, ambiguous)), contract.ErrInvalidConfig)
	}
	assertCode(t, r.Init(writeConfig(t, body)), 0)
	event := contract.DataReadyEvent{AppName: "shared", DataAddr: "mock://data/test", Bucket: "output", Key: "k", SessionID: "s"}
	assertCode(t, r.Notify(event, contract.FunctionIdentity{AppName: "shared", SOName: "first.so", FuncName: "run"}), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{AppName: "shared", SOName: "second.so", FuncName: "run"}), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{AppName: "shared", SOName: "fallback.so", FuncName: "run"}), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	if got := strings.Join(libraries, ","); got != "second.so,first.so,fallback.so,fallback.so" {
		t.Fatalf("unexpected routing: %s", got)
	}
}

func TestDirectBatchRetryWithoutBucketTrigger(t *testing.T) {
	clock := testclock.New()
	first := [3]int{11, 22, 33}
	next := [3]int{44, 55, 66}
	firstAddr, nextAddr := "mock://data/first", "mock://data/next"
	data := map[string][3]int{firstAddr: first, nextAddr: next}
	event := contract.DataReadyEvent{
		AppName: "smc_demo", Bucket: "direct-only", Key: "batch", SessionID: "session",
		DataAddr: firstAddr,
	}
	source := contract.FunctionIdentity{AppName: event.AppName, SOName: "direct_source.so", FuncName: "direct_source"}
	var attempts []contract.TaskInvocation
	var consumed [][3]int
	retried := make(chan struct{})
	r := engine.New(engine.Dependencies{
		Clock: clock,
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
		}),
		Pool: poolFunc(func(task contract.TaskInvocation) contract.EnqueueResult {
			attempts = append(attempts, task)
			if len(attempts) == 1 {
				return contract.EnqueueNoCapacity
			}
			consumed = append(consumed, data[task.DataAddr])
			if len(attempts) == 3 {
				close(retried)
			}
			return contract.EnqueueAccepted
		}),
	})
	defer r.Close()
	assertCode(t, r.Init(samplePath), 0)
	assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	if len(attempts) != 0 {
		t.Fatal("unmatched bucket unexpectedly produced a task")
	}
	assertCode(t, r.Notify(event, source), 0)
	event.DataAddr = nextAddr
	assertCode(t, r.Notify(event, source), 0)
	const delay = 10 * time.Millisecond
	waitRetryTimer(t, clock, clock.Now().Add(delay))
	clock.Advance(delay)
	select {
	case <-retried:
	case <-time.After(5 * time.Second):
		t.Fatal("original batch was not retried")
	}
	if len(attempts) != 3 || attempts[0].TaskID == "" || attempts[1].TaskID == "" ||
		attempts[0].TaskID == attempts[1].TaskID || attempts[2].TaskID != attempts[0].TaskID {
		t.Fatalf("TaskID was not stable across retry or unique across tasks: %+v", attempts)
	}
	got := append([]contract.TaskInvocation(nil), attempts...)
	for i := range got {
		got[i].TaskID = ""
	}
	want := contract.TaskInvocation{
		AppName: event.AppName, SOName: "direct_processor.so", FuncName: "direct_processor",
		DataAddr: firstAddr, SessionID: event.SessionID,
	}
	wantNext := want
	wantNext.DataAddr = nextAddr
	if !reflect.DeepEqual(got, []contract.TaskInvocation{want, wantNext, want}) ||
		!reflect.DeepEqual(consumed, [][3]int{next, first}) {
		t.Fatalf("batch retry lost the original token or data: attempts=%+v consumed=%v", attempts, consumed)
	}
}

func TestDefaultPoolSharesQueueAcrossApps(t *testing.T) {
	r := engine.New(engine.Dependencies{
		Probe: probeFunc(func(context.Context, config.Domain, contract.FunctionInfo) (resource.Snapshot, error) {
			return resource.Snapshot{CPUAvailable: 8, MemoryAvailable: 1 << 30}, nil
		}),
	})
	defer r.Close()
	defer func() {
		for {
			if _, ok := mockpool.TryDequeue(); !ok {
				return
			}
		}
	}()
	assertCode(t, r.Init(samplePath), 0)
	assertCode(t, r.Init(writeConfig(t, strings.ReplaceAll(string(mustReadConfig(t)), "smc_demo", "other"))), 0)
	addr := "mock://data/shared"
	apps := []string{"smc_demo", "other"}
	for _, app := range apps {
		event := contract.DataReadyEvent{AppName: app, Bucket: "b_input", Key: "ready", SessionID: "session", DataAddr: addr}
		assertCode(t, r.Notify(event, contract.FunctionIdentity{}), 0)
	}
	for _, app := range apps {
		got, ok := mockpool.TryDequeue()
		if !ok || got.TaskID == "" || got.AppName != app || got.SOName != "producer.so" ||
			got.FuncName != "producer" || got.SessionID != "session" || got.DataAddr != addr {
			t.Fatalf("shared queue: got %+v (present=%v), app=%s", got, ok, app)
		}
	}
	if extra, ok := mockpool.TryDequeue(); ok {
		t.Fatalf("unexpected queued task: %+v", extra)
	}
}

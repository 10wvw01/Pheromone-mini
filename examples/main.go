package main

import (
	"fmt"
	"log"
	"slices"

	"triggerEngine/api"
	"triggerEngine/mockpool"
)

type step struct {
	function string
	output   batchKey
	execute  func(api.TaskInvocation, []int) ([]int, error)
}

// main 运行示例并在执行失败时退出。
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run 初始化示例应用并运行数据驱动流程。
// 返回：操作失败原因，成功时为 nil。
func run() error {
	if err := initialize("examples/app.json", "examples/app-score.json", "examples/app-report.json"); err != nil {
		return err
	}

	sdk := newDemoSDK()
	// REady 只命中 normalized 的 IMMEDIATE。主流水后续提交 ready 时只应生成 validate。
	if err := runChain(sdk, batchKey{"ingest", "normalized", "REady"}, []int{999}, []step{
		{"fallback", batchKey{"ingest", "result", "fallback"}, mapValues(func(n int) int { return n })},
	}, []int{999}); err != nil {
		return err
	}

	ingestResult := batchKey{"ingest", "result", "ready"}
	scoreResult := batchKey{"score", "result", "ready"}
	reportResult := batchKey{"report", "result", "ready"}

	// App 1：IMMEDIATE → BY_NAME → DIRECT → BY_NAME，产生供其他 App 读取的数据。
	if err := runChain(sdk, batchKey{"ingest", "input", "ready"}, []int{1, 2, 3}, []step{
		{"normalize", batchKey{"ingest", "normalized", "ready"}, mapValues(func(n int) int { return n * 2 })},
		{"validate", batchKey{"ingest", "validated", "ready"}, mapValues(func(n int) int { return n + 1 })},
		{"enrich", batchKey{"ingest", "enriched", "ready"}, mapValues(func(n int) int { return n * 10 })},
		{"publish", ingestResult, mapValues(func(n int) int { return n })},
	}, []int{30, 50, 70}); err != nil {
		return err
	}

	// App 2：外部 Actor 在 ingest 完成后提交本 App 的权重。
	// load 从 SDK 显式读取 ingest/result/ready，再和本地权重相乘。
	if err := runChain(sdk, batchKey{"score", "input", "ready"}, []int{2, 3, 4}, []step{
		{"load", batchKey{"score", "loaded", "ready"}, combine(sdk, ingestResult, func(a, b int) int { return a * b })},
		{"weight", batchKey{"score", "weighted", "ready"}, mapValues(func(n int) int { return n + 5 })},
		{"publish", scoreResult, mapValues(func(n int) int { return n })},
	}, []int{65, 155, 285}); err != nil {
		return err
	}

	// App 3：Actor 提交本地基数。join 依次按 App 读取两个同名 result/ready，
	// 相加并提交到本 App，后续仍通过本 App 的 DIRECT 和 IMMEDIATE 继续执行。
	join := func(task api.TaskInvocation, input []int) ([]int, error) {
		total, err := combine(sdk, ingestResult, add)(task, input)
		if err != nil {
			return nil, err
		}
		return combine(sdk, scoreResult, add)(task, total)
	}
	if err := runChain(sdk, batchKey{"report", "input", "ready"}, []int{1, 1, 1}, []step{
		{"join", batchKey{"report", "joined", "ready"}, join},
		{"summarize", batchKey{"report", "summary", "ready"}, mapValues(func(n int) int { return n })},
		{"publish", reportResult, mapValues(func(n int) int { return n })},
	}, []int{96, 206, 356}); err != nil {
		return err
	}

	fmt.Println("E2E passed")
	return nil
}

// runChain 提交首批输入并逐阶段验证链路输出。
// 参数：sdk 为指向 demoSDK 的引用；key 为用于匹配或索引数据的键；input 为一组 int；steps 为一组 step；want 为测试期望值。
// 返回：操作失败原因，成功时为 nil。
func runChain(sdk *demoSDK, key batchKey, input []int, steps []step, want []int) error {
	// 跨 App 链的入口由 Actor 提交本地批次，来源函数标识为空。
	if err := sdk.commit(key, session, input, api.FunctionIdentity{}); err != nil {
		return err
	}
	for _, step := range steps {
		task, ok := mockpool.TryDequeue()
		expected := api.TaskInvocation{
			AppName: key.app, FuncName: step.function, SOName: step.function + ".so",
			SessionID: session, DataAddr: sdk.records[key].addr,
		}
		if !ok || task.TaskID == "" || task.AppName != expected.AppName ||
			task.FuncName != expected.FuncName || task.SOName != expected.SOName ||
			task.SessionID != expected.SessionID || task.DataAddr != expected.DataAddr {
			return fmt.Errorf("%s: want queued task %+v, got %+v (present=%t)", key.app, expected, task, ok)
		}
		// 执行侧只把不透明 DataAddr token 交给 Mock Data SDK 解析。
		input, err := sdk.readObject(task.DataAddr)
		if err != nil {
			return err
		}
		values := input.values
		fmt.Printf("%s/%s session=%s batch=%v\n", task.AppName, task.FuncName, task.SessionID, values)
		output, err := step.execute(task, values)
		if err != nil {
			return err
		}
		if err := sendObject(sdk, task, step.output, output); err != nil {
			return err
		}
		key = step.output
	}
	if unexpected, ok := mockpool.TryDequeue(); ok {
		return fmt.Errorf("%s: unexpected extra task: %+v", key.app, unexpected)
	}
	got, err := sdk.read(key, session)
	if err != nil {
		return err
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("%s: result %v, want %v", key.app, got, want)
	}
	fmt.Printf("%s/%s/%s = %v\n", key.app, key.bucket, key.key, got)
	return nil
}

// sendObject 模拟任务通过 send_object 把产出的整批数据交给 Data SDK。
// 参数：sdk 为指向 demoSDK 的引用；task 为待处理的任务调用；key 为用于匹配或索引数据的键；data 为当前解析或处理的输入数据。
// 返回：操作失败原因，成功时为 nil。
func sendObject(sdk *demoSDK, task api.TaskInvocation, key batchKey, data []int) error {
	source := api.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName}
	return sdk.commit(key, task.SessionID, data, source)
}

// mapValues 构造逐元素应用变换的任务处理函数。
// 参数：transform 为对每个输入元素执行的转换回调。
// 返回：用于该步骤的回调 func(api.TaskInvocation, []int) ([]int, error)。
func mapValues(transform func(int) int) func(api.TaskInvocation, []int) ([]int, error) {
	return func(_ api.TaskInvocation, values []int) ([]int, error) {
		out := make([]int, len(values))
		for i, value := range values {
			out[i] = transform(value)
		}
		return out, nil
	}
}

// add 求两个整数之和。
// 参数：a 为该操作所述的数值；b 为待访问的共享区或编码缓冲区。
// 返回：两个输入整数之和。
func add(a, b int) int { return a + b }

// combine 构造读取远端批次后逐元素合并的处理函数。
// 参数：sdk 为指向 demoSDK 的引用；remote 为batchKey 值；operation 为要执行或重放的操作。
// 返回：用于该步骤的回调 func(api.TaskInvocation, []int) ([]int, error)。
func combine(sdk *demoSDK, remote batchKey, operation func(int, int) int) func(api.TaskInvocation, []int) ([]int, error) {
	return func(task api.TaskInvocation, local []int) ([]int, error) {
		other, err := sdk.read(remote, task.SessionID)
		if err != nil {
			return nil, err
		}
		if len(local) != len(other) {
			return nil, fmt.Errorf("batch length mismatch: %d and %d", len(local), len(other))
		}
		fmt.Printf("  SDK read %s/%s/%s -> %s/%s\n", remote.app, remote.bucket, remote.key, task.AppName, task.FuncName)
		result := make([]int, len(local))
		for i, value := range local {
			result[i] = operation(value, other[i])
		}
		return result, nil
	}
}

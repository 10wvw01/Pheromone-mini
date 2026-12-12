package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"triggerEngine/internal/config"
)

const nodeSchedulerYAML = `node_scheduler:
  app_config_paths:
    - /etc/pheromone/apps/app-a.json
    - /etc/pheromone/apps/app-b.json
  node_lock_path: /run/pheromone/node.lock
  node_socket_path: /run/pheromone/node.sock
  node_socket_dir_mode: "0770"
  node_socket_mode: "0660"
  socket_group: pheromone
  queue_socket_path: /run/pheromone/queue.sock
  source_pending:
    max_tasks: 128
    max_bytes: 8192
  shutdown_timeout_ms: 5000
  source_settle_timeout_ms: 1000
  process_monitor_interval_ms: 100
  cgroup:
    mode: EXTERNAL_MANAGED
`

const queueYAML = `queue:
  instance:
    lock_path: /run/pheromone/queue.lock
    control_shm_name: /pheromone_q_v1_control
    abi_version: 2
  task_input:
    capacity_slots: 128
    max_inflight: 16
    lease_duration_ms: 3000
    renew_interval_ms: 500
  task_output:
    capacity_slots_per_process: 64
    max_inflight_per_process: 8
    lease_duration_ms: 3000
    renew_interval_ms: 500
  message:
    max_payload_bytes: 4096
    max_frame_bytes: 8192
  transfer_journal:
    capacity_records: 32
  idempotency:
    request_result_cache_entries_per_client: 128
    request_result_retention_ms: 30000
    max_outstanding_requests_per_client: 16
    max_request_sequence_window: 64
    max_client_instances: 128
  ipc:
    socket_path: /run/pheromone/queue.sock
    socket_dir_mode: "0770"
    socket_mode: "0660"
    socket_group: pheromone
`

// TestParseNodeAndQueueConfigs 验证示例 Node 和 Queue 配置能解析。
// 参数：t 为测试上下文，用于断言及清理。
func TestParseNodeAndQueueConfigs(t *testing.T) {
	node, err := config.ParseNodeSchedulerConfig([]byte(nodeSchedulerYAML))
	if err != nil {
		t.Fatal(err)
	}
	queue, err := config.ParseQueueProcessConfig([]byte(queueYAML))
	if err != nil {
		t.Fatal(err)
	}
	if err := config.ValidateNodeQueueConfig(node, queue); err != nil {
		t.Fatal(err)
	}
	dirMode, socketMode, err := node.SocketModes()
	if err != nil {
		t.Fatal(err)
	}
	if dirMode.Perm() != 0770 || socketMode.Perm() != 0660 {
		t.Fatalf("unexpected Node socket modes: %o / %o", dirMode.Perm(), socketMode.Perm())
	}
}

// TestParseRejectsUnknownFieldsAndInvalidLease 验证未知字段和非法租约配置被拒绝。
// 参数：t 为测试上下文，用于断言及清理。
func TestParseRejectsUnknownFieldsAndInvalidLease(t *testing.T) {
	unknown := strings.Replace(nodeSchedulerYAML, "mode: EXTERNAL_MANAGED", "mode: EXTERNAL_MANAGED\n    typo: true", 1)
	if _, err := config.ParseNodeSchedulerConfig([]byte(unknown)); err == nil {
		t.Fatal("unknown YAML field was accepted")
	}
	invalid := strings.Replace(queueYAML, "renew_interval_ms: 500", "renew_interval_ms: 1200", 1)
	if _, err := config.ParseQueueProcessConfig([]byte(invalid)); err == nil {
		t.Fatal("renew interval greater than lease/3 was accepted")
	}
}

// TestNodeQueueConfigRequiresPendingCapacityForOneMaxPayload 验证待处理容量足以容纳一条最大载荷。
// 参数：t 为测试上下文，用于断言及清理。
func TestNodeQueueConfigRequiresPendingCapacityForOneMaxPayload(t *testing.T) {
	nodeYAML := strings.Replace(nodeSchedulerYAML, "max_bytes: 8192", "max_bytes: 1024", 1)
	node, err := config.ParseNodeSchedulerConfig([]byte(nodeYAML))
	if err != nil {
		t.Fatal(err)
	}
	queue, err := config.ParseQueueProcessConfig([]byte(queueYAML))
	if err != nil {
		t.Fatal(err)
	}
	if err := config.ValidateNodeQueueConfig(node, queue); err == nil {
		t.Fatal("Source Pending Queue smaller than max ForwardTask payload was accepted")
	}
}

// appJSON 生成用于摘要测试的应用 JSON。
// 参数：appName 为数据归属的应用名称；key 为用于匹配或索引数据的键；reverse 为是否成功、命中或满足该函数所述条件。
// 返回：该操作生成或使用的文本。
func appJSON(appName, key string, reverse bool) string {
	functions := `[
    {"so_name":"z.so","func_name":"z","resource":{"cpu_cores":1,"memory_mb":16}},
    {"so_name":"a.so","func_name":"a","resource":{"cpu_cores":1,"memory_mb":16}}
  ]`
	triggers := `[
    {"bucket":"b2","trigger_name":"trigger-z","primitive_type":"BY_NAME","primitive":{"function":{"so_name":"z.so","func_name":"z"},"key_name":"KEY"}},
    {"bucket":"b1","trigger_name":"trigger-a","primitive_type":"IMMEDIATE","primitive":{"function":{"so_name":"a.so","func_name":"a"}}}
  ]`
	if reverse {
		functions = `[
      {"resource":{"memory_mb":16,"cpu_cores":1},"func_name":"a","so_name":"a.so"},
      {"resource":{"memory_mb":16,"cpu_cores":1},"func_name":"z","so_name":"z.so"}
    ]`
		triggers = `[
      {"primitive":{"function":{"func_name":"a","so_name":"a.so"}},"primitive_type":"IMMEDIATE","trigger_name":"trigger-a","bucket":"b1"},
      {"primitive":{"key_name":"KEY","function":{"func_name":"z","so_name":"z.so"}},"primitive_type":"BY_NAME","trigger_name":"trigger-z","bucket":"b2"}
    ]`
	}
	triggers = strings.ReplaceAll(triggers, `"KEY"`, fmt.Sprintf("%q", key))
	return fmt.Sprintf(`{
  "app_name":%q,
  "version":"1",
  "scheduler":{
    "resource_probe":{}
  },
  "functions":%s,
  "dependencies":[],
  "triggers":%s
}`, appName, functions, triggers)
}

// TestAppConfigDigestCanonicalizesPathsWhitespaceAndArrayOrder 验证摘要会归一化路径、空白和数组顺序。
// 参数：t 为测试上下文，用于断言及清理。
func TestAppConfigDigestCanonicalizesPathsWhitespaceAndArrayOrder(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "first.json")
	second := filepath.Join(dir, "second.json")
	if err := os.WriteFile(first, []byte(appJSON("app-a", "ready", false)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, []byte("  \n"+appJSON("app-a", "ready", true)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a, err := config.AppConfigDigest([]string{first})
	if err != nil {
		t.Fatal(err)
	}
	b, err := config.AppConfigDigest([]string{second})
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("canonical digest differs for equivalent app.json: %s != %s", a, b)
	}
	if len(a) != 64 {
		t.Fatalf("SHA-256 digest length = %d", len(a))
	}
}

// TestAppConfigDigestChangesWhenTriggerSemanticsChange 验证触发语义变化会改变摘要。
// 参数：t 为测试上下文，用于断言及清理。
func TestAppConfigDigestChangesWhenTriggerSemanticsChange(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "first.json")
	second := filepath.Join(dir, "second.json")
	if err := os.WriteFile(first, []byte(appJSON("app-a", "ready", false)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, []byte(appJSON("app-a", "completed", false)), 0600); err != nil {
		t.Fatal(err)
	}
	a, err := config.AppConfigDigest([]string{first})
	if err != nil {
		t.Fatal(err)
	}
	b, err := config.AppConfigDigest([]string{second})
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("digest did not change when BY_NAME key changed")
	}
}

// TestDeploymentAppRejectsLegacyDelayQueue 验证部署配置拒绝旧延迟队列选项。
// 参数：t 为测试上下文，用于断言及清理。
func TestDeploymentAppRejectsLegacyDelayQueue(t *testing.T) {
	body := appJSON("app-a", "ready", false)
	if _, err := config.Parse([]byte(body)); err != nil {
		t.Fatal(err)
	}
	legacy := strings.Replace(body, `"scheduler":{`, `"scheduler":{"delay_queue":{"enabled":false,"retry_interval_ms":10,"max_wait_ms":100},`, 1)
	if legacy == body {
		t.Fatal("test failed to inject legacy configuration")
	}
	if _, err := config.Parse([]byte(legacy)); err == nil {
		t.Fatal("deployment parser accepted obsolete delay_queue")
	}
}

// TestLoadNodeManifestResolvesRelativeAppPaths 验证 Node 清单按自身位置解析相对路径。
// 参数：t 为测试上下文，用于断言及清理。
func TestLoadNodeManifestResolvesRelativeAppPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "node_scheduler.yaml")
	body := strings.Replace(nodeSchedulerYAML, "/etc/pheromone/apps/app-a.json", "apps/app-a.json", 1)
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadNodeSchedulerConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AppConfigPaths[0] != filepath.Join(dir, "apps", "app-a.json") {
		t.Fatalf("relative app path not resolved: %q", cfg.AppConfigPaths[0])
	}
}

// TestV07DeploymentSamplesLoad 验证仓库示例部署配置可加载。
// 参数：t 为测试上下文，用于断言及清理。
func TestV07DeploymentSamplesLoad(t *testing.T) {
	root := filepath.Join("..", "..", "config")
	node, err := config.LoadNodeSchedulerConfig(filepath.Join(root, "node_scheduler.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	queue, err := config.LoadQueueProcessConfig(filepath.Join(root, "queue.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := config.ValidateNodeQueueConfig(node, queue); err != nil {
		t.Fatal(err)
	}
	if _, err := config.AppConfigDigest(node.AppConfigPaths); err != nil {
		t.Fatal(err)
	}
}

// TestV07RejectsCollidingPathsAndZeroSocketMode 验证路径冲突和零权限模式被拒绝。
// 参数：t 为测试上下文，用于断言及清理。
func TestV07RejectsCollidingPathsAndZeroSocketMode(t *testing.T) {
	for _, invalid := range []string{
		strings.Replace(nodeSchedulerYAML, "/run/pheromone/node.lock", "/run/pheromone/./node.sock", 1),
		strings.Replace(nodeSchedulerYAML, "0660", "0000", 1),
	} {
		if _, err := config.ParseNodeSchedulerConfig([]byte(invalid)); err == nil {
			t.Fatalf("accepted invalid Node configuration:\n%s", invalid)
		}
	}
	for _, invalid := range []string{
		strings.Replace(queueYAML, "/run/pheromone/queue.lock", "/run/pheromone/./queue.sock", 1),
		strings.Replace(queueYAML, "0660", "0000", 1),
	} {
		if _, err := config.ParseQueueProcessConfig([]byte(invalid)); err == nil {
			t.Fatalf("accepted invalid Queue configuration:\n%s", invalid)
		}
	}
	node, err := config.ParseNodeSchedulerConfig([]byte(nodeSchedulerYAML))
	if err != nil {
		t.Fatal(err)
	}
	queue, err := config.ParseQueueProcessConfig([]byte(queueYAML))
	if err != nil {
		t.Fatal(err)
	}
	queue.Instance.LockPath = "/run/pheromone/./node.lock"
	if err := config.ValidateNodeQueueConfig(node, queue); err == nil {
		t.Fatal("accepted shared Node and Queue lock path")
	}
}

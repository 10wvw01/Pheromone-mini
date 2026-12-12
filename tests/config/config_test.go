package config

import (
	"math"
	"os"
	"strings"
	"testing"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
)

// fixture 构造应用配置测试输入。
// 参数：t 为测试上下文，用于断言及清理。
// 返回：该操作生成或使用的文本。
func fixture(t testing.TB) string {
	t.Helper()
	body, err := os.ReadFile("testdata/app.json")
	if err != nil {
		t.Fatal(err)
	}
	return strings.ReplaceAll(string(body), "\r\n", "\n")
}

// TestConfig 验证应用配置解析和索引。
// 参数：t 为测试上下文，用于断言及清理。
func TestConfig(t *testing.T) {
	raw := fixture(t)
	app, err := config.Parse([]byte(raw))
	if err != nil || app.Name != "smc_demo" || len(app.Functions) != 4 || len(app.Buckets["b_shared"]) != 2 {
		t.Fatalf("TEST-APP-01: app=%+v err=%v", app, err)
	}
	t.Run("TEST-APP-08", func(t *testing.T) {
		app, err := config.Parse([]byte(strings.Replace(raw, "processor.so", "producer.so", 1)))
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"producer", "processor"} {
			if _, ok := app.Functions[contract.FunctionIdentity{AppName: app.Name, SOName: "producer.so", FuncName: name}]; !ok {
				t.Fatalf("missing %s in producer.so", name)
			}
		}
	})

	mutations := []struct{ id, from, to string }{
		{"TEST-APP-02/syntax", "{", "["},
		{"TEST-APP-02/trailing", "\"smc_demo\",", "\"smc_demo\",,"},
		{"TEST-APP-02/duplicate", "\"app_name\":", "\"app_name\": \"other\", \"app_name\":"},
		{"TEST-APP-02/case", "\"app_name\"", "\"App_Name\""},
		{"TEST-APP-02/unknown", "\"app_name\"", "\"execution\""},
		{"TEST-APP-02/long_string", "smc_demo", strings.Repeat("a", 4097)},
		{"TEST-APP-04", "\"functions\": [", "\"functions\": [null,"},
		{"TEST-APP-04/external", "\"functions\": [", "\"functions\": [\"functions.json\","},
		{"TEST-APP-05", "\"so_name\": \"producer.so\",", ""},
		{"TEST-APP-06", "\"func_name\": \"producer\",", ""},
		{"TEST-APP-07/duplicate_pair", `"so_name": "processor.so",` + "\n" + `      "func_name": "processor"`, `"so_name": "producer.so",` + "\n" + `      "func_name": "producer"`},
		{"TEST-APP-10/trigger", "\"function\": \"producer\"", "\"function\": \"unknown\""},
		{"TEST-APP-10/direct", "\"direct_source\"\n      ],", "\"unknown\"\n      ],"},
		{"TEST-APP-11/parent", "producer.so", "../producer.so"},
		{"TEST-APP-11/backslash", "producer.so", "root\\\\producer.so"},
		{"TEST-APP-12/zero_cpu", "\"cpu_cores\": 1", "\"cpu_cores\": 0"},
		{"TEST-APP-12/cpu_overflow", "\"cpu_cores\": 1", "\"cpu_cores\": 1e500"},
		{"TEST-APP-12/zero_memory", "\"memory_mb\": 128", "\"memory_mb\": 0"},
		{"TEST-APP-13/count", "\"device_count\": 0", "\"device_count\": -1"},
		{"TEST-APP-13/gpu", "\"memory_mb\": 0", "\"memory_mb\": -1"},
		{"TEST-APP-13/disk", "\"disk_mb\": 0", "\"disk_mb\": -1"},
		{"TEST-APP-13/network", "\"network_mbps\": 0", "\"network_mbps\": -1"},
		{"TEST-APP-15/count_overflow", "\"device_count\": 0", "\"device_count\": 4294967296"},
		{"TEST-APP-15/count_fraction", "\"device_count\": 0", "\"device_count\": 1.1"},
		{"TEST-APP-15/memory_overflow", "\"memory_mb\": 128", "\"memory_mb\": 17592186044416"},
		{"TEST-APP-15/gpu_overflow", "\"memory_mb\": 0", "\"memory_mb\": 17592186044416"},
		{"TEST-APP-15/disk_overflow", "\"disk_mb\": 0", "\"disk_mb\": 18446744073709551616"},
		{"TEST-DIR-09/duplicate_pair", "\"direct_processor\"\n      ]", "\"direct_processor\", \"direct_processor\"\n      ]"},
		{"removed_buckets", `"app_name": "smc_demo"`, `"app_name": "smc_demo", "buckets": ["b_input"]`},
		{"blank_trigger_bucket", `"bucket": "b_input"`, `"bucket": " "`},
		{"TEST-EVT-07/dependency", "\"DIRECT\"", "\"K_OUT_OF_N\""},
		{"TEST-EVT-07/trigger", "\"IMMEDIATE\"", "\"BY_SET\""},
		{"TEST-EVT-07/batch", "\"IMMEDIATE\"", "\"BY_BATCH_SIZE\""},
		{"TEST-EVT-07/key_name_missing", "\"key_name\": \"ready\"", "\"key_name\": \"\""},
		{"TEST-EVT-07/key_name_forbidden", "\"function\": \"producer\"", "\"function\": \"producer\", \"key_name\": \"x\""},
		{"TEST-RTE-29/path_missing", "\"disk_mb\": 0", "\"disk_mb\": 1"},
		{"TEST-RTE-30/domain_missing", "\"network_mbps\": 0", "\"network_mbps\": 1"},
	}
	for _, tt := range mutations {
		t.Run(tt.id, func(t *testing.T) {
			changed := strings.Replace(raw, tt.from, tt.to, 1)
			if changed == raw {
				t.Fatalf("fixture no longer contains %q", tt.from)
			}
			if app, err := config.Parse([]byte(changed)); app != nil || err == nil {
				t.Fatalf("invalid config accepted: app=%+v err=%v", app, err)
			}
		})
	}

	t.Run("TEST-APP-15/exact_limits", func(t *testing.T) {
		raw := strings.NewReplacer(
			"\"memory_mb\": 128", "\"memory_mb\": 17592186044415",
			"\"device_count\": 0", "\"device_count\": 4294967295",
		).Replace(raw)
		app, err := config.Parse([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		got := app.Functions[contract.FunctionIdentity{AppName: app.Name, SOName: "producer.so", FuncName: "producer"}].Resource
		if got.MemoryMB != math.MaxUint64/config.MiB || got.GPU.DeviceCount != math.MaxUint32 {
			t.Fatalf("boundaries lost precision: %+v", got)
		}
	})
	t.Run("reject_removed_trigger_option", func(t *testing.T) {
		for _, field := range []string{`"type": "DIRECT"`, `"primitive_type": "IMMEDIATE"`} {
			changed := strings.Replace(raw, field, `"trigger_option": 0, `+field, 1)
			if changed == raw {
				t.Fatalf("fixture missing %s", field)
			}
			if _, err := config.Parse([]byte(changed)); err == nil || !strings.Contains(err.Error(), "unknown field") {
				t.Fatalf("expected rejection for %s, got %v", field, err)
			}
		}
	})

}

// FuzzConfig 对应用配置解析器做模糊测试。
// 参数：f 为模糊测试上下文。
func FuzzConfig(f *testing.F) {
	body := fixture(f)
	for _, seed := range []string{body, "", "null", "{}", `{"app_name":"a","app_name":"b"}`,
		strings.Replace(body, "1000", "9223372036855", 1), strings.Replace(body, "128", "18446744073709551616", 1),
		strings.Replace(body, "IMMEDIATE", "BY_SET", 1), strings.Replace(body, "producer.so", "../producer.so", 1),
		strings.Replace(body, "smc_demo", strings.Repeat("x", 4097), 1)} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		app, err := config.Parse(data)
		if (err == nil) != (app != nil) {
			t.Fatalf("partial publication candidate: app=%+v error=%v", app, err)
		}
		if app != nil && (app.Name == "" || len(app.Functions) == 0) {
			t.Fatal("accepted invalid app shape")
		}
	})
}

// TestByNamePreservesExactKey 验证按名称匹配保留原始键。
// 参数：t 为测试上下文，用于断言及清理。
func TestByNamePreservesExactKey(t *testing.T) {
	raw := strings.Replace(fixture(t), `"key_name": "ready"`, `"key_name": " "`, 1)
	app, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("one-space key is nonempty: %v", err)
	}
	if got := app.Buckets["b_shared"][1].Key; got != " " {
		t.Fatalf("BY_NAME changed key to %q", got)
	}
}

// TestNetworkInterfaceName 验证网卡接口名称约束。
// 参数：t 为测试上下文，用于断言及清理。
func TestNetworkInterfaceName(t *testing.T) {
	body := fixture(t)
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"eth0.100", true},
		{"veth01234567890", true},
		{"veth012345678901", false},
		{"eth 0", false},
		{"eth0:1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(body, `"scheduler": {}`, `"scheduler": {"resource_probe":{"network_interface":"`+tc.name+`","network_limit_mbps":100}}`, 1)
			_, err := config.Parse([]byte(raw))
			if (err == nil) != tc.valid {
				t.Fatalf("interface %q validity %t, error=%v", tc.name, tc.valid, err)
			}
		})
	}
}

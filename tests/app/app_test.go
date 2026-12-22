package app_test

import (
	"os"
	"strings"
	"testing"
	"triggerEngine/internal/app"
)

func TestConfig(t *testing.T) {
	b, e := os.ReadFile("../../examples/v150/app.json")
	if e != nil {
		t.Fatal(e)
	}
	raw := string(b)
	for _, tc := range []struct{ name, from, to string }{
		{"valid", "", ""}, {"unknown", "app_name", "wrong"}, {"trailing", "", "{}"}, {"duplicate", "ResultDataB", "SessionDataA"}, {"category", "task\"", "invalid\""}, {"wrongTask", "\"task\"", "\"actor\""}, {"wrongMessage", "\"actor\"", "\"task\""}, {"unexported", "TaskA", "taskA"}, {"escape", "libvoicetask.so", "../x.so"}, {"resource", "0.5", "0"}, {"attach", "true", "null"}, {"conflict", "NewResultNotify", "TaskA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir() + "/app.json"
			s := strings.ReplaceAll(raw, tc.from, tc.to)
			if tc.from == "" {
				s = raw + tc.to
			}
			if e := os.WriteFile(path, []byte(s), 0600); e != nil {
				t.Fatal(e)
			}
			a, e := app.Load(path)
			if tc.name == "valid" {
				if e != nil || len(a.SHA) != 64 || !a.Functions[0].Matches("task", "data-a-ready") {
					t.Fatal(a, e)
				}
			} else if e == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}

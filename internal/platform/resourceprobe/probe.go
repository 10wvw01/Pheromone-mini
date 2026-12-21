package resourceprobe

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type Linux struct{ last, usage int64 }

func read(d, f string) string { b, _ := os.ReadFile(filepath.Join(d, f)); return string(b) }
func (p *Linux) Sample() (s c.Snapshot, err error) {
	root := "/sys/fs/cgroup"
	path := strings.TrimSpace(strings.TrimPrefix(read("/proc/self", "cgroup"), "0::"))
	d := filepath.Join(root, path)
	if !strings.HasPrefix(d, root) {
		return s, fmt.Errorf("invalid cgroup")
	}
	var usage int64
	if _, e := fmt.Sscanf(read(d, "cpu.stat"), "usage_usec %d", &usage); e != nil {
		return s, e
	}
	if _, e := fmt.Sscan(read(d, "memory.current"), &s.Used.Memory); e != nil {
		return s, e
	}
	for dir := d; dir != "/"; dir = filepath.Dir(dir) {
		var q, t, m int64
		fmt.Sscan(read(dir, "cpu.max"), &q, &t)
		fmt.Sscan(read(dir, "memory.max"), &m)
		if q > 0 && t > 0 && (s.Limit.CPU == 0 || q*1000/t < s.Limit.CPU) {
			s.Limit.CPU = q * 1000 / t
		}
		if m > 0 && (s.Limit.Memory == 0 || m < s.Limit.Memory) {
			s.Limit.Memory = m
		}
		if dir == root {
			break
		}
	}
	s.Limit.CPU = min(s.Limit.CPU, int64(runtime.NumCPU())*1000)
	s.At = timing.Now()
	dt, du := s.At-p.last, usage-p.usage
	first := p.last == 0
	p.last, p.usage = s.At, usage
	if first || dt <= 0 || du < 0 || s.Limit.CPU <= 0 || s.Limit.Memory <= 0 {
		return s, fmt.Errorf("quota or interval unavailable")
	}
	s.Used.CPU = du * 1000000 / dt
	return s, nil
}

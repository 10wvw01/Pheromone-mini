package process

import (
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
)

func BootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return "", fmt.Errorf("invalid Linux boot ID")
	}
	if decoded, err := hex.DecodeString(strings.ReplaceAll(id, "-", "")); err != nil || len(decoded) != 16 {
		return "", fmt.Errorf("invalid Linux boot ID")
	}
	return strings.ToLower(id), nil
}

// StartTicks identifies the actual process behind a PID, including when the
// kernel has reused a PID since registration.
func StartTicks(pid int) (uint64, error) {
	if pid < 1 {
		return 0, fmt.Errorf("invalid PID %d", pid)
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	// comm is parenthesized and may contain spaces and closing parentheses.
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 {
		return 0, fmt.Errorf("invalid /proc/%d/stat comm", pid)
	}
	fields := strings.Fields(string(data[end+1:]))
	if len(fields) <= 19 || fields[0] == "Z" || fields[0] == "X" || fields[0] == "x" {
		return 0, fmt.Errorf("process %d has exited or has unreadable start ticks", pid)
	}
	start, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || start == 0 {
		return 0, fmt.Errorf("invalid /proc/%d/stat start ticks", pid)
	}
	return start, nil
}

func ID(boot string, pid int, ticks uint64) string {
	return fmt.Sprintf("%s-%d-%d", boot, pid, ticks)
}

func Alive(pid int, ticks uint64) bool {
	start, err := StartTicks(pid)
	return err == nil && start == ticks
}

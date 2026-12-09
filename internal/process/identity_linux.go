package process

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

var ErrExited = errors.New("process has exited")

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
	if len(fields) <= 19 {
		return 0, fmt.Errorf("invalid /proc/%d/stat fields", pid)
	}
	if fields[0] == "Z" || fields[0] == "X" || fields[0] == "x" {
		return 0, ErrExited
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
	alive, err := Check(pid, ticks)
	return err == nil && alive
}

func Check(pid int, ticks uint64) (bool, error) {
	start, err := StartTicks(pid)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrExited) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return start == ticks, nil
}

func ParseID(boot, id string) (pid int, ticks uint64, ok bool) {
	suffix, found := strings.CutPrefix(id, boot+"-")
	if !found {
		return 0, 0, false
	}
	pidText, ticksText, found := strings.Cut(suffix, "-")
	if !found {
		return 0, 0, false
	}
	pid, pidErr := strconv.Atoi(pidText)
	ticks, ticksErr := strconv.ParseUint(ticksText, 10, 64)
	return pid, ticks, pidErr == nil && ticksErr == nil && pid > 0 && ticks > 0 && ID(boot, pid, ticks) == id
}

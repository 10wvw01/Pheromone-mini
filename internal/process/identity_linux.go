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

// BootID 读取当前主机的启动标识。
// 返回：系统启动标识及文件读取错误。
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
// StartTicks 从 proc 进程信息中提取启动时刻。
// 参数：pid 为操作系统进程号。
// 返回：进程启动时钟刻度及读取或解析错误。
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

// ID 根据进程信息生成可区分 PID 复用的身份。
// 参数：boot 为用于区分系统重启的启动标识；pid 为操作系统进程号；ticks 为用于校验 PID 复用的进程启动时钟刻度。
// 返回：可区分 PID 复用的进程身份字符串。
func ID(boot string, pid int, ticks uint64) string {
	return fmt.Sprintf("%s-%d-%d", boot, pid, ticks)
}

// Alive 判断身份对应的进程是否仍存活。
// 参数：pid 为操作系统进程号；ticks 为用于校验 PID 复用的进程启动时钟刻度。
// 返回：进程仍与指定身份匹配时为 true。
func Alive(pid int, ticks uint64) bool {
	alive, err := Check(pid, ticks)
	return err == nil && alive
}

// Check 比较 PID 的实际启动时刻与预期值。
// 参数：pid 为操作系统进程号；ticks 为用于校验 PID 复用的进程启动时钟刻度。
// 返回：PID 是否仍对应预期启动时刻，以及身份检查错误。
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

// ParseID 解析字符串形式的进程身份。
// 参数：boot 为用于区分系统重启的启动标识；id 为当前记录或对象的标识。
// 返回：进程号、启动刻度及标识能否按当前启动域解析。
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

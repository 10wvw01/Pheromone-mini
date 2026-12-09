package node

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"triggerEngine/internal/config"
	"triggerEngine/internal/process"
)

const cgroup2SuperMagic = 0x63677270

type cgroupManager struct {
	cfg config.CgroupConfig
}

func openCgroupManager(cfg config.CgroupConfig) (*cgroupManager, error) {
	if cfg.Mode != "NODE_MANAGED" {
		return nil, nil
	}
	path, err := filepath.EvalSymlinks(cfg.DelegatedPath)
	if err != nil {
		return nil, fmt.Errorf("resolve delegated cgroup: %w", err)
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return nil, fmt.Errorf("inspect delegated cgroup: %w", err)
	}
	if stat.Type != cgroup2SuperMagic {
		return nil, fmt.Errorf("NODE_MANAGED delegated_path must use cgroup v2")
	}
	cfg.DelegatedPath = path
	controllers, err := os.ReadFile(filepath.Join(path, "cgroup.controllers"))
	if err != nil {
		return nil, err
	}
	subtree := filepath.Join(path, "cgroup.subtree_control")
	enabled, err := os.ReadFile(subtree)
	if err != nil {
		return nil, err
	}
	var additions []string
	for _, controller := range []string{"cpu", "memory"} {
		if !slices.Contains(strings.Fields(string(controllers)), controller) {
			return nil, fmt.Errorf("delegated cgroup lacks %s controller", controller)
		}
		if !slices.Contains(strings.Fields(string(enabled)), controller) {
			additions = append(additions, "+"+controller)
		}
	}
	if len(additions) != 0 {
		if err := writeCgroup(subtree, strings.Join(additions, " ")); err != nil {
			return nil, fmt.Errorf("enable delegated cgroup controllers: %w", err)
		}
	}
	// Verify mkdir and delegated controller-file permissions even where both
	// controllers were already enabled.
	probe, err := os.MkdirTemp(path, ".pheromone-verify-")
	if err != nil {
		return nil, fmt.Errorf("test delegated cgroup creation: %w", err)
	}
	manager := &cgroupManager{cfg: cfg}
	err = errors.Join(manager.limits(probe), os.Remove(probe))
	if err != nil {
		return nil, fmt.Errorf("test delegated cgroup limits: %w", err)
	}
	return manager, nil
}

func (m *cgroupManager) attach(id string, pid int, ticks uint64) error {
	if m == nil {
		return nil
	}
	dir := filepath.Join(m.cfg.DelegatedPath, "pheromone-"+id)
	if err := os.Mkdir(dir, 0755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := m.limits(dir); err != nil {
		return err
	}
	if !process.Alive(pid, ticks) {
		return fmt.Errorf("process exited before cgroup placement")
	}
	members := filepath.Join(dir, "cgroup.procs")
	if err := writeCgroup(members, strconv.Itoa(pid)); err != nil {
		return err
	}
	data, err := os.ReadFile(members)
	if err != nil {
		return err
	}
	if !slices.Contains(strings.Fields(string(data)), strconv.Itoa(pid)) || !process.Alive(pid, ticks) {
		return fmt.Errorf("could not verify cgroup placement of process %d", pid)
	}
	return nil
}

func (m *cgroupManager) limits(dir string) error {
	quota := limitValue(m.cfg.CPUQuotaUS)
	if err := writeCgroup(filepath.Join(dir, "cpu.max"), quota+" "+strconv.FormatUint(m.cfg.CPUPeriodUS, 10)); err != nil {
		return err
	}
	return writeCgroup(filepath.Join(dir, "memory.max"), limitValue(m.cfg.MemoryMaxBytes))
}

func (m *cgroupManager) release(id string) error {
	if m == nil {
		return nil
	}
	err := os.Remove(filepath.Join(m.cfg.DelegatedPath, "pheromone-"+id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func limitValue(v uint64) string {
	if v == 0 {
		return "max"
	}
	return strconv.FormatUint(v, 10)
}

func writeCgroup(path, value string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	_, err = file.WriteString(value)
	return errors.Join(err, file.Close())
}

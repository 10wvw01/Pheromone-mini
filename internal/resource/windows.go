//go:build windows

package resource

import (
	"context"
	"fmt"
	"math/bits"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/timing"
)

var (
	kernel32                     = syscall.NewLazyDLL("kernel32.dll")
	getSystemTimes               = kernel32.NewProc("GetSystemTimes")
	getActiveProcessorGroupCount = kernel32.NewProc("GetActiveProcessorGroupCount")
	globalMemoryStatusEx         = kernel32.NewProc("GlobalMemoryStatusEx")
	getDiskFreeSpaceEx           = kernel32.NewProc("GetDiskFreeSpaceExW")
)

type windowsProbe struct {
	clock timing.Clock
	base  sampleCache[Snapshot]
}

// NewSystem selects the native Windows resource probe.
func NewSystem(clock timing.Clock) Probe {
	return &windowsProbe{clock: clock}
}

// Warm starts the shared CPU and memory sampler and waits for its first attempt.
func (p *windowsProbe) Warm(ctx context.Context, workers *sync.WaitGroup, _ string) {
	ready := p.base.startRefresh(ctx, workers, p.clock, rollingSample(ctx, p.clock, readWindowsCPU, readWindowsCPU,
		func(first, last windowsTimes, _ time.Duration, at time.Time) (Snapshot, time.Time, error) {
			return windowsSnapshot(first, last, at)
		}))
	waitForSample(ctx, ready)
}

func (p *windowsProbe) Read(ctx context.Context, domain config.Domain, fn contract.FunctionInfo) (Snapshot, error) {
	if requiresGPU(fn.Resource.GPU) || fn.Resource.NetworkMbps != 0 {
		return Snapshot{}, ReadFailure(fmt.Errorf("Windows system probe does not provide GPU or network bandwidth telemetry"))
	}
	s, _, err := p.base.get(ctx, p.clock, func() (Snapshot, time.Time, error) {
		return p.sample(ctx)
	})
	if err != nil {
		return Snapshot{}, err
	}
	if fn.Resource.DiskMB != 0 {
		path, err := syscall.UTF16PtrFromString(domain.DiskPath)
		if err != nil {
			return Snapshot{}, ReadFailure(fmt.Errorf("disk path: %w", err))
		}
		ok, _, callErr := getDiskFreeSpaceEx.Call(uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(&s.DiskAvailable)), 0, 0)
		if ok == 0 {
			return Snapshot{}, ReadFailure(fmt.Errorf("GetDiskFreeSpaceExW: %w", callErr))
		}
	}
	return s, nil
}

type windowsTimes struct {
	idle, kernel, user uint64
}

func readWindowsTimes() (windowsTimes, error) {
	var idle, kernel, user syscall.Filetime
	ok, _, err := getSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if ok == 0 {
		return windowsTimes{}, ReadFailure(fmt.Errorf("GetSystemTimes: %w", err))
	}
	ticks := func(t syscall.Filetime) uint64 {
		return uint64(t.HighDateTime)<<32 | uint64(t.LowDateTime)
	}
	return windowsTimes{ticks(idle), ticks(kernel), ticks(user)}, nil
}

// memoryStatusEx matches the Windows MEMORYSTATUSEX structure.
type memoryStatusEx struct {
	length, load                                             uint32
	totalPhysical, availablePhysical                         uint64
	totalPageFile, availablePageFile                         uint64
	totalVirtual, availableVirtual, availableExtendedVirtual uint64
}

func readWindowsCPU() (windowsTimes, error) {
	groups, _, err := getActiveProcessorGroupCount.Call()
	if groups != 1 {
		if groups == 0 {
			return windowsTimes{}, ReadFailure(fmt.Errorf("GetActiveProcessorGroupCount: %w", err))
		}
		return windowsTimes{}, ReadFailure(fmt.Errorf("Windows CPU sampling requires a single processor group, found %d", groups))
	}
	return readWindowsTimes()
}

func (p *windowsProbe) sample(ctx context.Context) (Snapshot, time.Time, error) {
	first, last, _, at, err := pair(ctx, p.clock, readWindowsCPU)
	if err != nil {
		return Snapshot{}, time.Time{}, err
	}
	return windowsSnapshot(first, last, at)
}

func windowsSnapshot(first, last windowsTimes, at time.Time) (Snapshot, time.Time, error) {
	available, err := windowsCPUAvailable(first, last, runtime.NumCPU())
	if err != nil {
		return Snapshot{}, time.Time{}, err
	}
	memory := memoryStatusEx{length: uint32(unsafe.Sizeof(memoryStatusEx{}))}
	ok, _, callErr := globalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&memory)))
	if ok == 0 {
		return Snapshot{}, time.Time{}, ReadFailure(fmt.Errorf("GlobalMemoryStatusEx: %w", callErr))
	}
	if memory.totalPhysical == 0 || memory.availablePhysical > memory.totalPhysical {
		return Snapshot{}, time.Time{}, ComputeFailure(fmt.Errorf("invalid Windows physical memory sample"))
	}
	limit := float64(runtime.NumCPU())
	return Snapshot{
		CPULimit: limit, CPUUsed: limit - available, CPUAvailable: available,
		MemoryLimit: memory.totalPhysical, MemoryUsed: memory.totalPhysical - memory.availablePhysical,
		MemoryAvailable: memory.availablePhysical, SampleTime: at, Source: "windows-host",
	}, at, nil
}

func windowsCPUAvailable(first, last windowsTimes, processors int) (float64, error) {
	if processors <= 0 || last.idle < first.idle || last.kernel < first.kernel || last.user < first.user {
		return 0, ComputeFailure(fmt.Errorf("invalid Windows CPU counters"))
	}
	// GetSystemTimes includes idle time in kernel time.
	idle := last.idle - first.idle
	kernel := last.kernel - first.kernel
	total, carry := bits.Add64(kernel, last.user-first.user, 0)
	if carry != 0 || total == 0 || idle > kernel {
		return 0, ComputeFailure(fmt.Errorf("inconsistent Windows CPU sample"))
	}
	return float64(processors) * (float64(idle) / float64(total)), nil
}

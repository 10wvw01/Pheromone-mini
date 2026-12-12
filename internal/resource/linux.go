//go:build linux

package resource

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/timing"
)

// netCounters 保存网卡累计接收和发送字节数，见 V0.6 §14.7。
type netCounters struct{ rx, tx uint64 }

// Linux 实现 V0.6 §14.2 和 §14.7 的 Linux 资源采集，按进程可见范围读取系统信息。
type Linux struct {
	clock timing.Clock
	gpu   GPU
	read  func(string) ([]byte, error)
	disk  func(string) (uint64, uint64, error)

	base     sampleCache[Snapshot]
	mu       sync.Mutex
	network  map[string]*sampleCache[networkWindow]
	bootOnce sync.Once
	bootID   string
}

// NewLinux 使用 Linux 系统接口创建资源采集器。
// 参数：clock 为timing.Clock 值；gpu 为GPU 值。
// 返回：指向 Linux 的引用。
func NewLinux(clock timing.Clock, gpu GPU) *Linux {
	return NewLinuxWithSystemReaders(clock, gpu, os.ReadFile, statDisk)
}

// NewLinuxWithSystemReaders 创建可指定底层文件与磁盘统计读取方式的采集器，支持 V0.6 附录 E §E.2 的文件替换。读取函数须支持并发调用，未提供时使用 Linux 系统接口。
// 参数：clock 为timing.Clock 值；gpu 为GPU 值；read 为采集下一份原始资源读数的回调；disk 为用于该步骤的回调 func(string) (uint64, uint64, error)。
// 返回：指向 Linux 的引用。
func NewLinuxWithSystemReaders(clock timing.Clock, gpu GPU, read func(string) ([]byte, error), disk func(string) (uint64, uint64, error)) *Linux {
	if read == nil {
		read = os.ReadFile
	}
	if disk == nil {
		disk = statDisk
	}
	return &Linux{clock: clock, gpu: gpu, read: read, disk: disk, network: make(map[string]*sampleCache[networkWindow])}
}

// SubscribeSnapshotUpdates observes only successful CPU and memory cache
// refreshes. A slow reporter always receives the latest available version.
// SubscribeSnapshotUpdates 订阅资源快照提交通知。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：接收通道 <-chan SnapshotUpdate；操作失败原因，成功时为 nil。
func (l *Linux) SubscribeSnapshotUpdates(ctx context.Context) (<-chan SnapshotUpdate, error) {
	if ctx == nil {
		return nil, fmt.Errorf("nil snapshot subscription context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	updates := make(chan SnapshotUpdate, 1)
	l.base.observe(ctx, l.clock, func(snapshot Snapshot, sequence uint64) {
		snapshot.CPUResourceDomainIDs = slices.Clone(snapshot.CPUResourceDomainIDs)
		snapshot.MemoryResourceDomainIDs = slices.Clone(snapshot.MemoryResourceDomainIDs)
		update := SnapshotUpdate{Sequence: sequence, SampledAtMonotonicRawNS: snapshot.SampledAtMonotonicRawNS, Snapshot: snapshot}
		select {
		case <-updates:
		default:
		}
		updates <- update
	}, func() { close(updates) })
	return updates, nil
}

// Read 按 V0.6 §14.1 采集必查的 CPU、内存和任务声明的可选资源，并复核样本时效。
// 参数：ctx 为控制等待、取消和截止时间的上下文；domain 为决定资源采样范围的配置域；fn 为含资源要求的函数定义。
// 返回：Snapshot 值；操作失败原因，成功时为 nil。
func (l *Linux) Read(ctx context.Context, domain config.Domain, fn contract.FunctionInfo) (Snapshot, error) {
	r := fn.Resource
	validNetwork := domain.NetworkInterface != "" && domain.NetworkLimitMbps != 0
	type networkResult struct {
		window networkWindow
		at     time.Time
		err    error
	}
	var networkRead <-chan networkResult
	if r.NetworkMbps != 0 && validNetwork && !l.base.validAt(l.clock.Now()) {
		// CPU 和网卡使用独立计数器。基础快照需刷新时，让两个采样窗口重叠。
		networkCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		result := make(chan networkResult, 1)
		networkRead = result
		go func() {
			window, at, err := l.sampleNetwork(networkCtx, domain.NetworkInterface)
			result <- networkResult{window, at, err}
		}()
	}
	readBase := func() (Snapshot, time.Time, error) { return l.sampleBase(ctx) }
	s, baseTime, err := l.base.get(ctx, l.clock, readBase)
	if err != nil {
		return Snapshot{}, err
	}
	// §14.7 只要求采集任务声明的可选资源。各项采样时间独立记录。
	var devices []Device
	var gpuTime, diskTime, networkTime time.Time
	var diskAvailable uint64
	var network networkWindow
	if requiresGPU(r.GPU) {
		if l.gpu == nil {
			return s, ReadFailure(fmt.Errorf("GPU telemetry adapter unavailable"))
		}
		gpuTime = l.clock.Now()
		devices, err = l.gpu.Devices(ctx)
		if err != nil {
			return s, ReadFailure(fmt.Errorf("GPU telemetry: %w", err))
		}
		// 采集成功但未发现设备时，用空列表表示有效结果。
		if devices == nil {
			devices = []Device{}
		}
	}
	if r.DiskMB != 0 {
		diskTime = l.clock.Now()
		blocks, blockSize, err := l.disk(domain.DiskPath)
		if err != nil {
			return s, ReadFailure(fmt.Errorf("statfs: %w", err))
		}
		// 将可用块数换算为字节时检查乘积是否溢出。
		high, free := bits.Mul64(blocks, blockSize)
		if blockSize == 0 || high != 0 {
			return s, ComputeFailure(fmt.Errorf("invalid statfs block size or available byte overflow"))
		}
		diskAvailable = free
	}
	if r.NetworkMbps != 0 {
		if !validNetwork {
			return s, ComputeFailure(fmt.Errorf("network resource domain incomplete"))
		}
		if networkRead != nil {
			result := <-networkRead
			network, networkTime, err = result.window, result.at, result.err
		}
		// 并行读取可能命中旧缓存，等待其他资源期间仍可能过期。
		if err == nil && (networkRead == nil || !fresh(l.clock.Now(), networkTime)) {
			network, networkTime, err = l.sampleNetwork(ctx, domain.NetworkInterface)
		}
		if err != nil {
			return s, err
		}
	}

	// 采集可选资源期间，先前的 CPU 和内存数据可能过期。
	// 遇到过期时重新采集一次，再检查各项采样时间。
	if !fresh(l.clock.Now(), baseTime) {
		s, baseTime, err = l.base.get(ctx, l.clock, readBase)
		if err != nil {
			return Snapshot{}, err
		}
	}
	// 用同一个时间点复核所有已采集数据的有效期。
	now := l.clock.Now()
	for _, at := range [...]time.Time{baseTime, gpuTime, diskTime, networkTime} {
		if !at.IsZero() && !fresh(now, at) {
			return Snapshot{}, ComputeFailure(fmt.Errorf("resource sample expired while checking other dimensions"))
		}
	}
	s.Devices, s.DiskAvailable = devices, diskAvailable
	s.CPUResourceDomainIDs = slices.Clone(s.CPUResourceDomainIDs)
	s.MemoryResourceDomainIDs = slices.Clone(s.MemoryResourceDomainIDs)
	if network.elapsed > 0 {
		s.network, s.networkLimit = network, domain.NetworkLimitMbps
		s.NetworkAvailable = math.Max(0, float64(domain.NetworkLimitMbps)-float64(network.bytes)*8000/float64(network.elapsed))
	}
	return s, nil
}

// statDisk 读取指定路径所在文件系统的可用块数和块大小。
// 参数：path 为要访问的文件或套接字路径。
// 返回：可用块数、每块字节数及文件系统读取错误。
func statDisk(path string) (uint64, uint64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, 0, err
	}
	// 优先使用分配单位。部分文件系统未填写 Frsize，按 Bsize 换算。
	size := stat.Frsize
	if size == 0 {
		size = stat.Bsize
	}
	if size <= 0 {
		return stat.Bavail, 0, nil
	}
	return stat.Bavail, uint64(size), nil
}

// Warm starts shared refresh workers and waits for their first sampling attempt.
// Warm 预热配置所需的资源快照。
// 参数：ctx 为控制等待、取消和截止时间的上下文；workers 为要启动的工作协程数；networkInterface 为要读取计数器的 Linux 网络接口名。
func (l *Linux) Warm(ctx context.Context, workers *sync.WaitGroup, networkInterface string) {
	base := l.base.startRefresh(ctx, workers, l.clock, rollingSample(ctx, l.clock,
		func() (baseSample, error) { return l.readBase(false) },
		func() (baseSample, error) { return l.readBase(true) }, baseSnapshot))
	if networkInterface != "" {
		read := func() (netCounters, error) { return l.readNetwork(networkInterface) }
		network := l.networkCache(networkInterface).startRefresh(ctx, workers, l.clock,
			rollingSample(ctx, l.clock, read, read, makeNetworkWindow))
		waitForSample(ctx, network)
	}
	waitForSample(ctx, base)
}

// networkCache 取得接口对应的网络采样缓存。
// 参数：name 为该操作生成或使用的文本。
// 返回：指向 sampleCache[networkWindow] 的引用。
func (l *Linux) networkCache(name string) *sampleCache[networkWindow] {
	// 每张网卡独立保存采样结果，避免不同设备之间混用计数。
	l.mu.Lock()
	c := l.network[name]
	if c == nil {
		c = &sampleCache[networkWindow]{}
		l.network[name] = c
	}
	l.mu.Unlock()
	return c
}

// sampleNetwork 采集指定网卡的网络统计。
// 参数：ctx 为控制等待、取消和截止时间的上下文；name 为该操作生成或使用的文本。
// 返回：该接口的网络采样窗口、采样时刻及采样错误。
func (l *Linux) sampleNetwork(ctx context.Context, name string) (networkWindow, time.Time, error) {
	return l.networkCache(name).get(ctx, l.clock, func() (networkWindow, time.Time, error) {
		return l.readNetworkWindow(ctx, name)
	})
}

// readNetworkWindow calculates the larger receive or transmit delta for the window.
// readNetworkWindow 读取能够计算速率的网络采样窗口。
// 参数：ctx 为控制等待、取消和截止时间的上下文；name 为该操作生成或使用的文本。
// 返回：用于计算带宽的网络采样窗口、完成时刻及采样错误。
func (l *Linux) readNetworkWindow(ctx context.Context, name string) (networkWindow, time.Time, error) {
	a, b, elapsed, at, err := pair(ctx, l.clock, func() (netCounters, error) { return l.readNetwork(name) })
	if err != nil {
		return networkWindow{}, at, err
	}
	return makeNetworkWindow(a, b, elapsed, at)
}

// makeNetworkWindow 用网络计数样本构建采样窗口。
// 参数：a 为netCounters 值；b 为待访问的共享区或编码缓冲区；elapsed 为时间间隔；at 为预期触发时刻。
// 返回：由起止读数得到的流量和时间窗口、采样时刻及校验错误。
func makeNetworkWindow(a, b netCounters, elapsed time.Duration, at time.Time) (networkWindow, time.Time, error) {
	if b.rx < a.rx || b.tx < a.tx {
		return networkWindow{}, at, ComputeFailure(fmt.Errorf("network byte counters moved backward"))
	}
	return networkWindow{bytes: max(b.rx-a.rx, b.tx-a.tx), elapsed: elapsed}, at, nil
}

// readNetwork 从 /proc/net/dev 读取指定网卡的累计收发字节数。
// 参数：name 为该操作生成或使用的文本。
// 返回：netCounters 值；操作失败原因，成功时为 nil。
func (l *Linux) readNetwork(name string) (netCounters, error) {
	body, err := l.text("/proc/net/dev")
	if err != nil {
		return netCounters{}, err
	}
	var counters netCounters
	foundInterface := false
	for line := range strings.SplitSeq(body, "\n") {
		device, stats, found := strings.Cut(line, ":")
		if !found || strings.TrimSpace(device) != name {
			continue
		}
		f := strings.Fields(stats)
		if foundInterface || len(f) != 16 {
			return netCounters{}, ParseFailure(fmt.Errorf("invalid /proc/net/dev statistics"))
		}
		rx, err1 := strconv.ParseUint(f[0], 10, 64)
		tx, err2 := strconv.ParseUint(f[8], 10, 64)
		if err1 != nil || err2 != nil {
			return netCounters{}, ParseFailure(fmt.Errorf("invalid /proc/net/dev byte counter"))
		}
		counters = netCounters{rx, tx}
		foundInterface = true
	}
	if !foundInterface {
		return netCounters{}, ReadFailure(fmt.Errorf("interface %q unavailable in /proc/net/dev", name))
	}
	return counters, nil
}

// text 读取系统文件文本，并为读取错误补充路径。
// 参数：path 为要访问的文件或套接字路径。
// 返回：该操作生成或使用的文本；操作失败原因，成功时为 nil。
func (l *Linux) text(path string) (string, error) {
	body, err := l.read(path)
	if err != nil {
		return "", ReadFailure(fmt.Errorf("read %s: %w", path, err))
	}
	return string(body), nil
}

// number 读取内容为一个无符号整数的系统文件。
// 参数：path 为要访问的文件或套接字路径。
// 返回：该操作所述的数值；操作失败原因，成功时为 nil。
func (l *Linux) number(path string) (uint64, error) {
	text, err := l.text(path)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(strings.TrimSpace(text), 10, 64)
	if err != nil {
		return 0, ParseFailure(fmt.Errorf("%s: expected unsigned integer", path))
	}
	return n, nil
}

// NewSystem selects the host resource probe on Linux.
// NewSystem 构造真实系统资源读取器。
// 参数：clock 为timing.Clock 值。
// 返回：Probe 值。
func NewSystem(clock timing.Clock) Probe {
	return NewLinux(clock, nil)
}

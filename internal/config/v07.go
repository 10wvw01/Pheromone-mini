package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

const maxIPCEnvelopeOverheadBytes uint64 = 512

const QueueABIVersion = 2

type NodeSchedulerConfig struct {
	AppConfigPaths           []string            `yaml:"app_config_paths"`
	NodeLockPath             string              `yaml:"node_lock_path"`
	NodeSocketPath           string              `yaml:"node_socket_path"`
	NodeSocketDirMode        string              `yaml:"node_socket_dir_mode"`
	NodeSocketMode           string              `yaml:"node_socket_mode"`
	SocketGroup              string              `yaml:"socket_group"`
	QueueSocketPath          string              `yaml:"queue_socket_path"`
	SourcePending            SourcePendingConfig `yaml:"source_pending"`
	ShutdownTimeoutMS        uint64              `yaml:"shutdown_timeout_ms"`
	SourceSettleTimeoutMS    uint64              `yaml:"source_settle_timeout_ms"`
	ProcessMonitorIntervalMS uint64              `yaml:"process_monitor_interval_ms"`
	Cgroup                   CgroupConfig        `yaml:"cgroup"`
}

type SourcePendingConfig struct {
	MaxTasks uint64 `yaml:"max_tasks"`
	MaxBytes uint64 `yaml:"max_bytes"`
}

type CgroupConfig struct {
	Mode           string `yaml:"mode"`
	DelegatedPath  string `yaml:"delegated_path"`
	CPUQuotaUS     uint64 `yaml:"cpu_quota_us"`
	CPUPeriodUS    uint64 `yaml:"cpu_period_us"`
	MemoryMaxBytes uint64 `yaml:"memory_max_bytes"`
}

type QueueProcessConfig struct {
	Instance        QueueInstanceConfig   `yaml:"instance"`
	TaskInput       QueueLaneConfig       `yaml:"task_input"`
	TaskOutput      QueueOutputConfig     `yaml:"task_output"`
	Message         QueueMessageConfig    `yaml:"message"`
	TransferJournal TransferJournalConfig `yaml:"transfer_journal"`
	Idempotency     IdempotencyConfig     `yaml:"idempotency"`
	IPC             QueueIPCConfig        `yaml:"ipc"`
}

type QueueInstanceConfig struct {
	LockPath       string `yaml:"lock_path"`
	ControlSHMName string `yaml:"control_shm_name"`
	ABIVersion     uint32 `yaml:"abi_version"`
}

type QueueLaneConfig struct {
	CapacitySlots   uint64 `yaml:"capacity_slots"`
	MaxInflight     uint64 `yaml:"max_inflight"`
	LeaseDurationMS uint64 `yaml:"lease_duration_ms"`
	RenewIntervalMS uint64 `yaml:"renew_interval_ms"`
}

type QueueOutputConfig struct {
	CapacitySlotsPerProcess uint64 `yaml:"capacity_slots_per_process"`
	MaxInflightPerProcess   uint64 `yaml:"max_inflight_per_process"`
	LeaseDurationMS         uint64 `yaml:"lease_duration_ms"`
	RenewIntervalMS         uint64 `yaml:"renew_interval_ms"`
}

type QueueMessageConfig struct {
	MaxPayloadBytes uint64 `yaml:"max_payload_bytes"`
	MaxFrameBytes   uint64 `yaml:"max_frame_bytes"`
}

type TransferJournalConfig struct {
	CapacityRecords uint64 `yaml:"capacity_records"`
}

type IdempotencyConfig struct {
	RequestResultCacheEntriesPerClient uint64 `yaml:"request_result_cache_entries_per_client"`
	RequestResultRetentionMS           uint64 `yaml:"request_result_retention_ms"`
	MaxOutstandingRequestsPerClient    uint64 `yaml:"max_outstanding_requests_per_client"`
	MaxRequestSequenceWindow           uint64 `yaml:"max_request_sequence_window"`
	MaxClientInstances                 uint64 `yaml:"max_client_instances"`
}

type QueueIPCConfig struct {
	SocketPath    string `yaml:"socket_path"`
	SocketDirMode string `yaml:"socket_dir_mode"`
	SocketMode    string `yaml:"socket_mode"`
	SocketGroup   string `yaml:"socket_group"`
}

type nodeSchedulerFile struct {
	NodeScheduler NodeSchedulerConfig `yaml:"node_scheduler"`
}

type queueProcessFile struct {
	Queue QueueProcessConfig `yaml:"queue"`
}

// LoadNodeSchedulerConfig 从路径读取 Node 配置并处理相对路径。
// 参数：path 为要访问的文件或套接字路径。
// 返回：已解析的 Node 配置及文件读取或校验错误。
func LoadNodeSchedulerConfig(path string) (NodeSchedulerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return NodeSchedulerConfig{}, fmt.Errorf("read node_scheduler.yaml: %w", err)
	}
	cfg, err := ParseNodeSchedulerConfig(data)
	if err != nil {
		return NodeSchedulerConfig{}, fmt.Errorf("parse node_scheduler.yaml: %w", err)
	}
	// Resolve relative app paths against the manifest's directory, not
	// the current working directory of individual Node/Local processes.
	abs, err := filepath.Abs(path)
	if err != nil {
		return NodeSchedulerConfig{}, err
	}
	for i, appPath := range cfg.AppConfigPaths {
		if !filepath.IsAbs(appPath) {
			appPath = filepath.Join(filepath.Dir(abs), appPath)
		}
		cfg.AppConfigPaths[i] = filepath.Clean(appPath)
	}
	if err := cfg.Validate(); err != nil {
		return NodeSchedulerConfig{}, err
	}
	return cfg, nil
}

// ParseNodeSchedulerConfig 解析并验证 Node YAML 配置。
// 参数：data 为当前解析或处理的输入数据。
// 返回：已解析的 Node 配置及格式或校验错误。
func ParseNodeSchedulerConfig(data []byte) (NodeSchedulerConfig, error) {
	var file nodeSchedulerFile
	if err := decodeStrictYAML(data, &file); err != nil {
		return NodeSchedulerConfig{}, err
	}
	if err := file.NodeScheduler.Validate(); err != nil {
		return NodeSchedulerConfig{}, err
	}
	return file.NodeScheduler, nil
}

// Validate 检查 Node 地址、权限和调度参数。
// 返回：操作失败原因，成功时为 nil。
func (c NodeSchedulerConfig) Validate() error {
	if len(c.AppConfigPaths) == 0 {
		return errors.New("node_scheduler.app_config_paths must not be empty")
	}
	seen := make(map[string]struct{}, len(c.AppConfigPaths))
	for i, path := range c.AppConfigPaths {
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("node_scheduler.app_config_paths[%d] must not be empty", i)
		}
		clean := filepath.Clean(path)
		if _, exists := seen[clean]; exists {
			return fmt.Errorf("node_scheduler.app_config_paths contains duplicate path %q", clean)
		}
		seen[clean] = struct{}{}
	}
	for name, path := range map[string]string{
		"node_lock_path": c.NodeLockPath, "node_socket_path": c.NodeSocketPath, "queue_socket_path": c.QueueSocketPath,
	} {
		if path == "" || !filepath.IsAbs(path) {
			return fmt.Errorf("node_scheduler.%s must be an absolute path", name)
		}
	}
	nodeSocket := filepath.Clean(c.NodeSocketPath)
	queueSocket := filepath.Clean(c.QueueSocketPath)
	nodeLock := filepath.Clean(c.NodeLockPath)
	if nodeSocket == queueSocket || nodeLock == nodeSocket || nodeLock == queueSocket {
		return errors.New("node_scheduler lock and socket paths must be distinct")
	}
	if strings.TrimSpace(c.SocketGroup) == "" {
		return errors.New("node_scheduler.socket_group must not be empty")
	}
	if _, err := parseSocketMode(c.NodeSocketDirMode); err != nil {
		return fmt.Errorf("node_scheduler.node_socket_dir_mode: %w", err)
	}
	if _, err := parseSocketMode(c.NodeSocketMode); err != nil {
		return fmt.Errorf("node_scheduler.node_socket_mode: %w", err)
	}
	if c.SourcePending.MaxTasks == 0 || c.SourcePending.MaxBytes == 0 {
		return errors.New("node_scheduler.source_pending.max_tasks and max_bytes must be positive")
	}
	if c.ShutdownTimeoutMS == 0 || c.SourceSettleTimeoutMS == 0 || c.ProcessMonitorIntervalMS == 0 {
		return errors.New("node_scheduler shutdown, source-settle and process-monitor intervals must be positive")
	}
	switch c.Cgroup.Mode {
	case "EXTERNAL_MANAGED":
		if c.Cgroup.DelegatedPath != "" || c.Cgroup.CPUQuotaUS != 0 || c.Cgroup.CPUPeriodUS != 0 || c.Cgroup.MemoryMaxBytes != 0 {
			return errors.New("node_scheduler.cgroup limits and delegated_path require NODE_MANAGED")
		}
	case "NODE_MANAGED":
		if !filepath.IsAbs(c.Cgroup.DelegatedPath) || filepath.Clean(c.Cgroup.DelegatedPath) != c.Cgroup.DelegatedPath {
			return errors.New("NODE_MANAGED requires an absolute, normalized cgroup delegated_path")
		}
		if c.Cgroup.CPUPeriodUS < 1000 || c.Cgroup.CPUPeriodUS > 1_000_000 ||
			(c.Cgroup.CPUQuotaUS != 0 && c.Cgroup.CPUQuotaUS < 1000) {
			return errors.New("NODE_MANAGED requires cpu_period_us in [1000, 1000000] and cpu_quota_us zero or at least 1000")
		}
	default:
		return fmt.Errorf("node_scheduler.cgroup.mode must be EXTERNAL_MANAGED or NODE_MANAGED")
	}
	return nil
}

// SocketModes 将 Node 配置中的权限转换成套接字文件模式。
// 返回：套接字目录权限、套接字文件权限及解析错误。
func (c NodeSchedulerConfig) SocketModes() (directoryMode, socketMode os.FileMode, err error) {
	directoryMode, err = parseSocketMode(c.NodeSocketDirMode)
	if err != nil {
		return 0, 0, err
	}
	socketMode, err = parseSocketMode(c.NodeSocketMode)
	return directoryMode, socketMode, err
}

// LoadQueueProcessConfig 从路径加载 Queue 配置。
// 参数：path 为要访问的文件或套接字路径。
// 返回：已解析的 Queue 配置及文件读取或校验错误。
func LoadQueueProcessConfig(path string) (QueueProcessConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return QueueProcessConfig{}, fmt.Errorf("read queue.yaml: %w", err)
	}
	cfg, err := ParseQueueProcessConfig(data)
	if err != nil {
		return QueueProcessConfig{}, fmt.Errorf("parse queue.yaml: %w", err)
	}
	return cfg, nil
}

// ParseQueueProcessConfig 解析并验证 Queue YAML 配置。
// 参数：data 为当前解析或处理的输入数据。
// 返回：已解析的 Queue 配置及格式或校验错误。
func ParseQueueProcessConfig(data []byte) (QueueProcessConfig, error) {
	var file queueProcessFile
	if err := decodeStrictYAML(data, &file); err != nil {
		return QueueProcessConfig{}, err
	}
	if err := file.Queue.Validate(); err != nil {
		return QueueProcessConfig{}, err
	}
	return file.Queue, nil
}

// Validate 检查 Queue 实例、容量和租约配置。
// 返回：操作失败原因，成功时为 nil。
func (c QueueProcessConfig) Validate() error {
	if c.Instance.LockPath == "" || !filepath.IsAbs(c.Instance.LockPath) {
		return errors.New("queue.instance.lock_path must be an absolute path")
	}
	if !strings.HasPrefix(c.Instance.ControlSHMName, "/") ||
		strings.Count(c.Instance.ControlSHMName, "/") != 1 ||
		strings.TrimPrefix(c.Instance.ControlSHMName, "/") == "" {
		return errors.New("queue.instance.control_shm_name must be a POSIX SHM name such as /pheromone_q_v1_control")
	}
	if c.Instance.ABIVersion != QueueABIVersion {
		return fmt.Errorf("queue.instance.abi_version must be %d, got %d", QueueABIVersion, c.Instance.ABIVersion)
	}
	if err := validateQueueLane("task_input", c.TaskInput); err != nil {
		return err
	}
	if c.TaskOutput.CapacitySlotsPerProcess == 0 || c.TaskOutput.MaxInflightPerProcess == 0 ||
		c.TaskOutput.MaxInflightPerProcess > c.TaskOutput.CapacitySlotsPerProcess {
		return errors.New("queue.task_output capacity_slots_per_process and max_inflight_per_process are invalid")
	}
	if err := validateLease("task_output", c.TaskOutput.LeaseDurationMS, c.TaskOutput.RenewIntervalMS); err != nil {
		return err
	}
	if c.Message.MaxPayloadBytes == 0 || c.Message.MaxFrameBytes == 0 ||
		c.Message.MaxPayloadBytes > math.MaxUint64-maxIPCEnvelopeOverheadBytes-4 {
		return errors.New("queue.message payload size is invalid or overflows frame sizing")
	}
	minFrameBytes := c.Message.MaxPayloadBytes + maxIPCEnvelopeOverheadBytes + 4
	if c.Message.MaxFrameBytes > math.MaxUint32 || c.Message.MaxFrameBytes < minFrameBytes {
		return errors.New("queue.message.max_frame_bytes must cover max_payload_bytes, the IPC envelope and 4-byte framing")
	}
	if c.TransferJournal.CapacityRecords == 0 || c.TransferJournal.CapacityRecords < c.TaskInput.MaxInflight {
		return errors.New("queue.transfer_journal.capacity_records must cover Task Input max_inflight")
	}
	i := c.Idempotency
	if i.RequestResultCacheEntriesPerClient == 0 || i.RequestResultRetentionMS == 0 ||
		i.MaxOutstandingRequestsPerClient == 0 || i.MaxRequestSequenceWindow == 0 || i.MaxClientInstances == 0 {
		return errors.New("queue.idempotency limits and retention must be positive")
	}
	if i.RequestResultCacheEntriesPerClient < i.MaxOutstandingRequestsPerClient {
		return errors.New("queue.idempotency request result cache must cover outstanding requests per client")
	}
	if i.MaxRequestSequenceWindow <= i.MaxOutstandingRequestsPerClient {
		return errors.New("queue.idempotency max_request_sequence_window must exceed max_outstanding_requests_per_client")
	}
	if c.IPC.SocketPath == "" || !filepath.IsAbs(c.IPC.SocketPath) ||
		filepath.Clean(c.IPC.SocketPath) == filepath.Clean(c.Instance.LockPath) || strings.TrimSpace(c.IPC.SocketGroup) == "" {
		return errors.New("queue.ipc socket_path must be absolute and socket_group must not be empty")
	}
	if _, err := parseSocketMode(c.IPC.SocketDirMode); err != nil {
		return fmt.Errorf("queue.ipc.socket_dir_mode: %w", err)
	}
	if _, err := parseSocketMode(c.IPC.SocketMode); err != nil {
		return fmt.Errorf("queue.ipc.socket_mode: %w", err)
	}
	return nil
}

// validateQueueLane 验证单个队列 lane 的容量和大小。
// 参数：name 为该操作生成或使用的文本；lane 为正在访问的共享内存队列。
// 返回：操作失败原因，成功时为 nil。
func validateQueueLane(name string, lane QueueLaneConfig) error {
	if lane.CapacitySlots == 0 || lane.MaxInflight == 0 || lane.MaxInflight > lane.CapacitySlots {
		return fmt.Errorf("queue.%s capacity_slots and max_inflight are invalid", name)
	}
	return validateLease(name, lane.LeaseDurationMS, lane.RenewIntervalMS)
}

// validateLease 检查租约期限的取值关系。
// 参数：name 为该操作生成或使用的文本；leaseMS 为初始租约时长，单位为毫秒；renewMS 为续租时申请的租约时长，单位为毫秒。
// 返回：操作失败原因，成功时为 nil。
func validateLease(name string, leaseMS, renewMS uint64) error {
	if leaseMS == 0 || renewMS == 0 || renewMS > leaseMS/3 {
		return fmt.Errorf("queue.%s renew_interval_ms must be positive and no greater than lease_duration_ms / 3", name)
	}
	return nil
}

// SocketModes 将 Queue 配置中的权限转换成套接字文件模式。
// 返回：套接字目录权限、套接字文件权限及解析错误。
func (c QueueProcessConfig) SocketModes() (directoryMode, socketMode os.FileMode, err error) {
	directoryMode, err = parseSocketMode(c.IPC.SocketDirMode)
	if err != nil {
		return 0, 0, err
	}
	socketMode, err = parseSocketMode(c.IPC.SocketMode)
	return directoryMode, socketMode, err
}

// ValidateNodeQueueConfig 验证 Node 与 Queue 的部署配置能否配套运行。
// 参数：node 为NodeSchedulerConfig 值；queue 为QueueProcessConfig 值。
// 返回：操作失败原因，成功时为 nil。
func ValidateNodeQueueConfig(node NodeSchedulerConfig, queue QueueProcessConfig) error {
	if err := node.Validate(); err != nil {
		return err
	}
	if err := queue.Validate(); err != nil {
		return err
	}
	if filepath.Clean(node.QueueSocketPath) != filepath.Clean(queue.IPC.SocketPath) {
		return errors.New("node_scheduler.queue_socket_path must match queue.ipc.socket_path")
	}
	nodePaths := []string{filepath.Clean(node.NodeLockPath), filepath.Clean(node.NodeSocketPath)}
	queueLock := filepath.Clean(queue.Instance.LockPath)
	for _, nodePath := range nodePaths {
		if nodePath == queueLock {
			return errors.New("queue lock path must differ from Node lock and socket paths")
		}
	}
	if node.SourcePending.MaxBytes < queue.Message.MaxPayloadBytes {
		return errors.New("node_scheduler.source_pending.max_bytes must hold at least one maximum-size ForwardTask payload")
	}
	return nil
}

// parseSocketMode 解析八进制套接字权限。
// 参数：value 为该操作生成或使用的文本。
// 返回：转换后的文件权限位及格式校验错误。
func parseSocketMode(value string) (os.FileMode, error) {
	if len(value) < 3 || len(value) > 4 {
		return 0, errors.New("mode must be a three- or four-digit octal string")
	}
	n, err := strconv.ParseUint(value, 8, 32)
	if err != nil || n == 0 || n > 0777 {
		return 0, errors.New("mode must be an octal permission value from 0001 through 0777")
	}
	return os.FileMode(n), nil
}

// decodeStrictYAML 严格解码单份 YAML 配置。
// 参数：data 为当前解析或处理的输入数据；target 为本次操作的目标。
// 返回：操作失败原因，成功时为 nil。
func decodeStrictYAML(data []byte, target any) error {
	if len(bytes.TrimSpace(data)) == 0 {
		return errors.New("configuration is empty")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode YAML: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("multiple YAML documents are not supported")
		}
		return fmt.Errorf("decode trailing YAML document: %w", err)
	}
	return nil
}

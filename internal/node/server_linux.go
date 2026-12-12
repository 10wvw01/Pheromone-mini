package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net"
	"os"
	"reflect"
	"sync"
	"time"

	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
	"triggerEngine/internal/queue"
)

type nodePeer struct {
	events chan ProcessStateEvent
	cancel context.CancelFunc
}

// publish 向 Node 客户端推送进程状态变化。
// 参数：event 为待处理的事件。
func (p *nodePeer) publish(event ProcessStateEvent) {
	select {
	case p.events <- event:
	default:
		p.cancel()
	}
}

// serve 启动接受 Node IPC 客户端的循环。
// 参数：ctx 为控制等待、取消和截止时间的上下文；listener 为接受客户端连接的监听器。
// 返回：操作失败原因，成功时为 nil。
func (s *scheduler) serve(ctx context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		workers.Add(1)
		go func(conn net.Conn) {
			defer workers.Done()
			if err := s.servePeer(ctx, conn); err != nil {
				slog.Debug("Node peer disconnected", "error", err)
			}
		}(conn)
	}
}

// servePeer 处理单个 Node 客户端会话。
// 参数：parent 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接。
// 返回：操作失败原因，成功时为 nil。
func (s *scheduler) servePeer(parent context.Context, conn net.Conn) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	peer := &nodePeer{events: make(chan ProcessStateEvent, 32), cancel: cancel}
	var once sync.Once
	var writer sync.WaitGroup
	err := ipc.ServeConnOrdered(ctx, conn, ipc.NodeProtocol, ipc.DefaultMaxFrameBytes,
		func(ctx context.Context, rpc *ipc.Peer, req ipc.IncomingRequest) (any, error) {
			once.Do(func() {
				writer.Add(1)
				go func() {
					defer writer.Done()
					var sequence uint64
					for {
						select {
						case <-ctx.Done():
							return
						case event := <-peer.events:
							sequence++
							payload, err := json.Marshal(event)
							if err != nil || rpc.SendEvent(ipc.EventEnvelope{
								EventID: rand.Text(), EventSequence: sequence, MessageType: "PROCESS_STATE_CHANGED", Payload: payload,
							}) != nil {
								cancel()
								return
							}
						}
					}
				}()
			})
			return s.handleNodeRequest(ctx, peer, req)
		})
	cancel()
	s.mu.Lock()
	for _, entry := range s.processes {
		if entry.peer == peer {
			entry.peer = nil
		}
	}
	s.mu.Unlock()
	writer.Wait()
	return err
}

// handleNodeRequest 按 Node 请求类型分派业务操作。
// 参数：ctx 为控制等待、取消和截止时间的上下文；peer 为请求所属的客户端会话；req 为本次调用的请求。
// 返回：与当前请求类型对应的值；操作失败原因，成功时为 nil。
func (s *scheduler) handleNodeRequest(ctx context.Context, peer *nodePeer, req ipc.IncomingRequest) (any, error) {
	switch req.MessageType {
	case "REGISTER_PROCESS":
		input, err := decodePayload[RegisterRequest](req)
		if err != nil {
			return nil, err
		}
		return s.register(ctx, input, peer)
	case "PROCESS_LOAD_REPORT":
		input, err := decodePayload[LoadReport](req)
		if err != nil {
			return nil, err
		}
		return s.report(input)
	case "UNREGISTER_PROCESS":
		input, err := decodePayload[UnregisterRequest](req)
		if err != nil {
			return nil, err
		}
		return s.unregister(ctx, input)
	default:
		return nil, nodeError("INVALID_ARGUMENT", "unknown Node operation")
	}
}

// decodePayload 将入站请求负载解码成指定类型。
// 参数：req 为本次调用的请求。
// 返回：T 值；操作失败原因，成功时为 nil。
func decodePayload[T any](req ipc.IncomingRequest) (T, error) {
	var value T
	decoder := json.NewDecoder(bytes.NewReader(req.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, nodeError("INVALID_ARGUMENT", err.Error())
	}
	return value, nil
}

// nodeError 构造 Node RPC 错误。
// 参数：code 为机器可读的错误状态码；message 为用于诊断的文字说明。
// 返回：指向 ipc.RPCError 的引用。
func nodeError(code, message string) *ipc.RPCError {
	return &ipc.RPCError{Code: code, Message: message}
}

// register 验证并注册业务进程并准备运行所需资源。
// 参数：ctx 为控制等待、取消和截止时间的上下文；req 为本次调用的请求；peer 为请求所属的客户端会话。
// 返回：RegisterResponse 值；操作失败原因，成功时为 nil。
func (s *scheduler) register(ctx context.Context, req RegisterRequest, peer *nodePeer) (RegisterResponse, error) {
	if req.NodeBootID != s.bootID || !process.Alive(req.PID, req.StartTicks) {
		return RegisterResponse{}, nodeError("INVALID_PROCESS_IDENTITY", "NodeBootID, PID or StartTicks does not match a live process")
	}
	if req.ConfigDigest != s.digest {
		return RegisterResponse{}, nodeError("CONFIG_DIGEST_MISMATCH", "application configuration digest differs")
	}
	id := process.ID(s.bootID, req.PID, req.StartTicks)
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.mu.Lock()
	if !s.queueReady {
		s.mu.Unlock()
		return RegisterResponse{}, nodeError("NODE_NOT_READY", "Queue Watcher is synchronizing")
	}
	if entry := s.processes[id]; entry != nil {
		if entry.state == StateDraining || entry.state == StateDead {
			s.mu.Unlock()
			return RegisterResponse{}, nodeError("PROCESS_ID_CONFLICT", "process identity is already retiring or retired")
		}
		entry.peer = peer
		entry.registered = true
		response := s.registerResponse(id, entry)
		s.mu.Unlock()
		return response, nil
	}
	s.mu.Unlock()

	if err := s.cgroup.attach(id, req.PID, req.StartTicks); err != nil {
		return RegisterResponse{}, nodeError("INVALID_PROCESS_IDENTITY", "cgroup placement failed: "+err.Error())
	}
	operation, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var output queue.QueueDescriptor
	err := s.queue.Call(operation, "CREATE_TASK_OUTPUT", queue.CreateTaskOutputRequest{
		ProcessID: id, PID: req.PID, StartTicks: req.StartTicks, NodeBootID: s.bootID, ConfigDigest: s.digest,
	}, &output)
	if err != nil {
		s.badQueueConnection(err)
		if queue.IsCode(err, queue.CodeProcessIDConflict) {
			return RegisterResponse{}, nodeError("PROCESS_ID_CONFLICT", err.Error())
		}
		return RegisterResponse{}, nodeError("QUEUE_PROCESS_UNAVAILABLE", err.Error())
	}
	if output.QueueState != queue.QueueStateActive {
		return RegisterResponse{}, nodeError("PROCESS_ID_CONFLICT", "process queue is no longer ACTIVE")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := &registration{output: output, state: StateNotReady, peer: peer, registered: true}
	s.processes[id] = entry
	s.signal()
	return s.registerResponse(id, entry), nil
}

// registerResponse 从注册记录构造返回客户端的响应。
// 参数：id 为当前记录或对象的标识；entry 为业务进程的注册记录。
// 返回：RegisterResponse 值。
func (s *scheduler) registerResponse(id string, entry *registration) RegisterResponse {
	return RegisterResponse{
		ProcessID: id, ProcessState: entry.state, ConfigDigest: s.digest, TaskInput: s.input, TaskOutput: entry.output,
	}
}

// 链路控制器需要用这些周期性快照确认资源状态，其余运行按 Debug 诊断处理。
var logResourceSnapshot = func() func(*slog.Logger, string, ...any) {
	if os.Getenv("PHEROMONE_CHAIN_CONTROL") == "1" {
		return ipc.ControlEvent
	}
	return ipc.Trace
}()

// report 更新并校验业务进程负载报告。
// 参数：report 为业务进程上报的负载信息。
// 返回：LoadResult 值；操作失败原因，成功时为 nil。
func (s *scheduler) report(report LoadReport) (LoadResult, error) {
	result := LoadResult{ProcessID: report.ProcessID, Sequence: report.Sequence}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.processes[report.ProcessID]
	if entry == nil || !entry.registered || entry.state == StateDraining || entry.state == StateDead {
		result.Status = "UNKNOWN_PROCESS"
		return result, nil
	}
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return result, err
	}
	switch {
	case report.NodeBootID != s.bootID || report.Sequence == 0 || report.SampledAtMonotonicRawNS == 0 ||
		report.SampledAtMonotonicRawNS > now || math.IsNaN(report.CPUAvailableCores) ||
		math.IsInf(report.CPUAvailableCores, 0) || report.CPUAvailableCores < 0 ||
		!validDomains(report.CPUResourceDomainIDs) || !validDomains(report.MemoryResourceDomainIDs) ||
		report.CgroupVersion < 0 || report.CgroupVersion > 2:
		result.Status = "INVALID_REPORT"
	case report.Sequence == entry.report.Sequence:
		result.Status = "DUPLICATE"
		if !reflect.DeepEqual(report, entry.report) {
			result.Status = "SEQUENCE_CONFLICT"
		}
	case report.Sequence < entry.report.Sequence || !freshReport(report, now):
		result.Status = "STALE"
	default:
		if entry.report.Sequence == 0 {
			slog.Info("Node received initial resource snapshot", "process_id", report.ProcessID, "pid", entry.output.PID,
				"cpu_domains", report.CPUResourceDomainIDs, "memory_domains", report.MemoryResourceDomainIDs,
				"cgroup_path", report.CgroupPath, "cgroup_version", report.CgroupVersion,
				"report_age_ns", now-report.SampledAtMonotonicRawNS)
		}
		entry.report = report
		logResourceSnapshot(slog.Default(), "Node accepted resource snapshot", "process_id", report.ProcessID, "sequence", report.Sequence,
			"cpu_available", report.CPUAvailableCores, "memory_available", report.MemoryAvailableBytes,
			"sampled_at_monotonic_raw_ns", report.SampledAtMonotonicRawNS,
			"cpu_domains", report.CPUResourceDomainIDs, "memory_domains", report.MemoryResourceDomainIDs, "cgroup", report.CgroupPath)
		result.Status = "ACCEPTED"
		s.updateEligibility(report.ProcessID, entry, now)
		s.signal()
	}
	return result, nil
}

// validDomains 校验报告中的资源域标识。
// 参数：ids 为一组 string。
// 返回：是否成功、命中或满足该函数所述条件。
func validDomains(ids []string) bool {
	if len(ids) == 0 {
		return false
	}
	for _, id := range ids {
		if id == "" {
			return false
		}
	}
	return true
}

// unregister 注销业务进程并返回资源退役结果。
// 参数：ctx 为控制等待、取消和截止时间的上下文；req 为本次调用的请求。
// 返回：UnregisterResponse 值；操作失败原因，成功时为 nil。
func (s *scheduler) unregister(ctx context.Context, req UnregisterRequest) (UnregisterResponse, error) {
	if req.ProcessID == "" || req.ReasonCode == "" {
		return UnregisterResponse{}, nodeError("INVALID_ARGUMENT", "Unregister requires ProcessID and reason")
	}
	s.mu.Lock()
	entry := s.processes[req.ProcessID]
	if entry == nil {
		s.mu.Unlock()
		return UnregisterResponse{}, nodeError("PROCESS_NOT_REGISTERED", "process is unknown")
	}
	if entry.state != StateDraining && entry.state != StateDead {
		entry.drainUntil = time.Now().Add(time.Duration(s.cfg.SourceSettleTimeoutMS) * time.Millisecond)
		s.setState(req.ProcessID, entry, StateDraining, req.ReasonCode)
	}
	s.mu.Unlock()
	s.signal()
	operation, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	response, err := s.retire(operation, req.ProcessID)
	if err != nil {
		s.badQueueConnection(err)
		return UnregisterResponse{}, nodeError("QUEUE_PROCESS_UNAVAILABLE", err.Error())
	}
	return response, nil
}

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

func (p *nodePeer) publish(event ProcessStateEvent) {
	select {
	case p.events <- event:
	default:
		p.cancel()
	}
}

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

func decodePayload[T any](req ipc.IncomingRequest) (T, error) {
	var value T
	decoder := json.NewDecoder(bytes.NewReader(req.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, nodeError("INVALID_ARGUMENT", err.Error())
	}
	return value, nil
}

func nodeError(code, message string) *ipc.RPCError {
	return &ipc.RPCError{Code: code, Message: message}
}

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

func (s *scheduler) registerResponse(id string, entry *registration) RegisterResponse {
	return RegisterResponse{
		ProcessID: id, ProcessState: entry.state, ConfigDigest: s.digest, TaskInput: s.input, TaskOutput: entry.output,
	}
}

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
		ipc.Trace(slog.Default(), "Node accepted resource snapshot", "process_id", report.ProcessID, "sequence", report.Sequence,
			"cpu_available", report.CPUAvailableCores, "memory_available", report.MemoryAvailableBytes,
			"sampled_at_monotonic_raw_ns", report.SampledAtMonotonicRawNS,
			"cpu_domains", report.CPUResourceDomainIDs, "memory_domains", report.MemoryResourceDomainIDs, "cgroup", report.CgroupPath)
		result.Status = "ACCEPTED"
		s.updateEligibility(report.ProcessID, entry, now)
		s.signal()
	}
	return result, nil
}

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

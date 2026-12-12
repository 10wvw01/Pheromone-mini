package queue

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/logging"
	"triggerEngine/internal/process"
)

// TestTransferSIGKILLRecovery 验证强制终止后的转移恢复。
// 参数：t 为测试上下文，用于断言及清理。
func TestTransferSIGKILLRecovery(t *testing.T) {
	for _, cut := range []struct {
		name        string
		state       uint32
		targetExits bool
		want        TransferStatus
	}{
		{"PREPARED", journalPrepared, false, TransferCommitted},
		{"DEST_STAGED", journalDestStaged, false, TransferCommitted},
		{"COMMITTED", journalCommitted, false, TransferCommitted},
		{"SOURCE_ACKED", journalSourceAcked, false, TransferCommitted},
		{"PUBLISHED", journalPublished, false, TransferCommitted},
		{"PREPARED_TARGET_EXIT", journalPrepared, true, TransferAborted},
		{"COMMITTED_TARGET_EXIT", journalCommitted, true, TransferCommitted},
	} {
		t.Run(cut.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cfg := testStorageConfig(t, "sigkill-"+cut.name)
			cfg.TaskInput.MaxInflight, cfg.TaskInput.LeaseDurationMS = 1, 60_000
			cfg.TaskOutput.CapacitySlotsPerProcess, cfg.TaskOutput.MaxInflightPerProcess, cfg.TaskOutput.LeaseDurationMS = 1, 1, 60_000
			cfg.Message.MaxFrameBytes = 4096
			cfg.TransferJournal.CapacityRecords = 1
			cfg.Idempotency = config.IdempotencyConfig{
				MaxClientInstances: 4, RequestResultCacheEntriesPerClient: 8, MaxOutstandingRequestsPerClient: 2,
				MaxRequestSequenceWindow: 4, RequestResultRetentionMS: 60_000,
			}
			dir, err := os.MkdirTemp("", "pheromone-cut.")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			cfg.IPC.SocketPath = filepath.Join(dir, "queue.sock")
			wire, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(dir, "cut")
			first := startTransferHelper(t, ctx, dir, wire, marker, cut.state)
			dialWhenReady(t, ctx, cfg.IPC.SocketPath)
			source := newServiceTestClient(t, cfg)
			target := newServiceTestClient(t, cfg)
			var output QueueDescriptor
			zero := (&queueStorage{}).descriptor(registryRecord{}, "")
			targetPID := os.Getpid()
			var targetProcess *exec.Cmd
			if cut.targetExits {
				targetProcess = exec.CommandContext(ctx, "sleep", "60")
				if err := targetProcess.Start(); err != nil {
					t.Fatal(err)
				}
				targetPID = targetProcess.Process.Pid
				t.Cleanup(func() {
					if targetProcess.ProcessState == nil {
						_ = targetProcess.Process.Kill()
						_ = targetProcess.Wait()
					}
				})
			}
			start, err := process.StartTicks(targetPID)
			if err != nil {
				t.Fatal(err)
			}
			callService(t, ctx, source, "CREATE_TASK_OUTPUT", CreateTaskOutputRequest{
				ProcessID: process.ID(zero.NodeBootID, targetPID, start), PID: targetPID, StartTicks: start, NodeBootID: zero.NodeBootID, ConfigDigest: zero.ConfigDigest,
			}, &output)
			t.Cleanup(func() { _ = unlinkIfPresent(outputSHMName(cfg.Instance.ControlSHMName, output.OwnerProcessID)) })
			var input, observed SubscriptionSnapshot
			callService(t, ctx, source, "SUBSCRIBE", SubscribeRequest{
				QueueID: TaskInputQueueID, SubscriberID: "node", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
			}, &input)
			subscribeTarget := SubscribeRequest{
				QueueID: output.QueueID, QueueGeneration: output.QueueGeneration, SubscriberID: "local",
				Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
			}
			callService(t, ctx, target, "SUBSCRIBE", subscribeTarget, &observed)
			write := WriteRequest{QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: ForwardTask{
				TaskID: "sigkill:1", SourceProcessID: "source", AppName: "app", FuncName: "f", SOName: "f.so",
				DataAddr: "mock://batch/opaque", SessionID: cut.name,
			}}
			callService(t, ctx, source, "TRY_WRITE", write, nil)
			var original Delivery
			callService(t, ctx, source, "RECEIVE", ReceiveRequest{
				QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, SubscriptionID: input.SubscriptionID,
			}, &original)
			req := TransferRequest{
				SourceQueueID: input.QueueID, SourceQueueGeneration: input.QueueGeneration, SourceDeliveryID: original.DeliveryID,
				TargetQueueID: output.QueueID, TargetQueueGeneration: output.QueueGeneration, TargetProcessID: output.OwnerProcessID,
			}
			unknown := make(chan error, 1)
			go func() { unknown <- source.Call(ctx, "TRANSFER", req, nil) }()
			waitForCut(t, ctx, marker)
			if err := first.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			if err := first.Wait(); !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("Queue helper did not die from SIGKILL: %v", err)
			}
			if err := <-unknown; !IsCode(err, CodeQueueProcessUnavailable) {
				t.Fatalf("expected unknown transfer outcome, got %v", err)
			}
			if targetProcess != nil {
				if err := targetProcess.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				_ = targetProcess.Wait()
			}
			reopened := startTransferHelper(t, ctx, dir, wire, marker, 0)
			dialWhenReady(t, ctx, cfg.IPC.SocketPath)
			var transfer TransferResult
			// Replay the exact RequestID before the connection has subscribed.
			callService(t, ctx, source, "TRANSFER", req, &transfer)
			if transfer.Status != cut.want || transfer.TaskID != write.Task.TaskID {
				t.Fatalf("recovered original RequestID = %+v", transfer)
			}
			if cut.targetExits {
				if err := target.Call(ctx, "SUBSCRIBE", subscribeTarget, nil); !IsCode(err, CodeQueueRetired) {
					t.Fatalf("dead target accepted a subscription: %v", err)
				}
				t.Logf("cut=%s killed_queue=%d killed_target=%d recovered_queue=%d status=%s",
					cut.name, first.Process.Pid, targetPID, reopened.Process.Pid, transfer.Status)
				return
			}
			recoveredSource := newServiceTestClient(t, cfg)
			callService(t, ctx, recoveredSource, "SUBSCRIBE", SubscribeRequest{
				QueueID: TaskInputQueueID, SubscriberID: "node-restarted", Mode: SubscriptionConsumer, EventMask: []string{EventReadable},
			}, &input)
			callService(t, ctx, recoveredSource, "TRANSFER", req, &transfer)
			if transfer.Status != TransferCommitted || transfer.TaskID != write.Task.TaskID {
				t.Fatalf("recovered Transfer = %+v", transfer)
			}
			callService(t, ctx, target, "SUBSCRIBE", subscribeTarget, &observed)
			var received Delivery
			callService(t, ctx, target, "RECEIVE", ReceiveRequest{
				QueueID: output.QueueID, QueueGeneration: output.QueueGeneration, SubscriptionID: observed.SubscriptionID,
			}, &received)
			write.Task.TargetProcessID = output.OwnerProcessID
			if received.Task != write.Task {
				t.Fatalf("target after recovery = %+v, want %+v", received.Task, write.Task)
			}
			callService(t, ctx, target, "ACK", AckRequest{
				QueueID: output.QueueID, QueueGeneration: output.QueueGeneration, DeliveryID: received.DeliveryID,
			}, nil)
			if err := recoveredSource.Call(ctx, "RECEIVE", ReceiveRequest{
				QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, SubscriptionID: input.SubscriptionID,
			}, nil); !IsCode(err, CodeQueueEmpty) {
				t.Fatalf("source redelivered after COMMITTED: %v", err)
			}
			t.Logf("cut=%s killed_pid=%d recovered_pid=%d task_id=%s delivery=%s",
				cut.name, first.Process.Pid, reopened.Process.Pid, transfer.TaskID, received.DeliveryID)
		})
	}
}

// startTransferHelper 启动用于制造转移中断的子进程。
// 参数：t 为测试上下文，用于断言及清理；ctx 为控制等待、取消和截止时间的上下文；dir 为待读写的目录路径；cfg 为用于本次操作的配置；marker 为该操作生成或使用的文本；state 为读取或发布的状态值。
// 返回：指向 exec.Cmd 的引用。
func startTransferHelper(t *testing.T, ctx context.Context, dir string, cfg []byte, marker string, state uint32) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQueueTransferHelper$")
	cmd.Env = append(os.Environ(), "PHEROMONE_CUT_CONFIG="+string(cfg), "PHEROMONE_CUT_MARKER="+marker,
		"PHEROMONE_CUT_STATE="+strconv.FormatUint(uint64(state), 10))
	log, err := os.Create(filepath.Join(dir, "queue-"+strconv.FormatUint(uint64(state), 10)+".log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		if t.Failed() {
			if data, err := os.ReadFile(log.Name()); err == nil {
				t.Logf("Queue helper: %s", data)
			}
		}
	})
	return cmd
}

// TestQueueTransferHelper 在子进程执行测试指定的 Queue 操作。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueTransferHelper(t *testing.T) {
	raw := os.Getenv("PHEROMONE_CUT_CONFIG")
	manifest := os.Getenv("PHEROMONE_CUT_QUEUE_YAML")
	if raw == "" && manifest == "" {
		t.Skip("only runs as the independent Queue fault-injection process")
	}
	if err := logging.Configure(false); err != nil {
		t.Fatal(err)
	}
	var cfg config.QueueProcessConfig
	var identity controlIdentity
	registrySlots := 3
	if manifest != "" {
		var err error
		cfg, identity, err = loadQueueDeployment(manifest)
		if err != nil {
			t.Fatal(err)
		}
		registrySlots = int(cfg.Idempotency.MaxClientInstances) + 1
	} else if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	state, err := strconv.ParseUint("0"+os.Getenv("PHEROMONE_CUT_STATE"), 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	storage, err := openQueueStorageChecked(cfg, identity, registrySlots, process.Check)
	if err != nil {
		t.Fatal(err)
	}
	defer storage.close()
	if state != 0 {
		storage.afterJournalState = func(reached uint32) {
			if uint64(reached) == state {
				if err := os.WriteFile(os.Getenv("PHEROMONE_CUT_MARKER"), []byte("committed state"), 0600); err != nil {
					panic(err)
				}
				<-t.Context().Done()
			}
		}
	}
	if method := os.Getenv("PHEROMONE_CUT_BEFORE_METHOD"); method != "" {
		storage.beforeRequest = func(req ipc.IncomingRequest) {
			if req.MessageType != method {
				return
			}
			if armed := os.Getenv("PHEROMONE_CUT_ARMED"); armed != "" {
				if _, err := os.Stat(armed); err != nil {
					return
				}
			}
			if prefix := os.Getenv("PHEROMONE_CUT_QUEUE_PREFIX"); prefix != "" {
				var target struct {
					QueueID string `json:"queue_id"`
				}
				if json.Unmarshal(req.Payload, &target) != nil || !strings.HasPrefix(target.QueueID, prefix) {
					return
				}
			}
			if err := os.WriteFile(os.Getenv("PHEROMONE_CUT_MARKER"), []byte(req.RequestID), 0600); err != nil {
				panic(err)
			}
			release := os.Getenv("PHEROMONE_CUT_RELEASE")
			for {
				if release != "" {
					if _, err := os.Stat(release); err == nil {
						return
					}
				}
				select {
				case <-t.Context().Done():
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
	}

	listener, err := ipc.ListenUnix(cfg.IPC.SocketPath, 0700, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := serveQueue(t.Context(), listener, storage); err != nil {
		t.Fatal(err)
	}
}

// newServiceTestClient 构造连接测试服务的客户端。
// 参数：t 为测试上下文，用于断言及清理；cfg 为用于本次操作的配置。
// 返回：指向 Client 的引用。
func newServiceTestClient(t *testing.T, cfg config.QueueProcessConfig) *Client {
	t.Helper()
	client, err := NewClient(cfg.IPC.SocketPath, uint32(cfg.Message.MaxFrameBytes))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// callService 发送测试请求并解码响应。
// 参数：t 为测试上下文，用于断言及清理；ctx 为控制等待、取消和截止时间的上下文；client 为指向 Client 的引用；op 为当前执行的操作名；input 为与当前请求类型对应的值；output 为与当前请求类型对应的值。
func callService(t *testing.T, ctx context.Context, client *Client, op string, input, output any) {
	t.Helper()
	if err := client.Call(ctx, op, input, output); err != nil {
		t.Fatalf("%s: %v", op, err)
	}
}

// dialWhenReady 轮询直到可连接服务。
// 参数：t 为测试上下文，用于断言及清理；ctx 为控制等待、取消和截止时间的上下文；socket 为部署使用的 Unix 套接字路径。
func dialWhenReady(t *testing.T, ctx context.Context, socket string) {
	t.Helper()
	dialer := net.Dialer{}
	for ctx.Err() == nil {
		conn, err := dialer.DialContext(ctx, "unix", socket)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Queue Socket not available: %v", ctx.Err())
}

// waitForCut 等待转移到达测试指定的中断点。
// 参数：t 为测试上下文，用于断言及清理；ctx 为控制等待、取消和截止时间的上下文；marker 为该操作生成或使用的文本。
func waitForCut(t *testing.T, ctx context.Context, marker string) {
	t.Helper()
	for ctx.Err() == nil {
		if _, err := os.Stat(marker); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Transfer did not reach crash cut: %v", ctx.Err())
}

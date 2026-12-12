package queue

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"triggerEngine/internal/config"
)

// TestQueueDeploymentIdentity 验证 Queue 部署身份的生成和校验。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueDeploymentIdentity(t *testing.T) {
	root := filepath.Join("..", "..", "config")
	t.Setenv("PHEROMONE_NODE_CONFIG", filepath.Join(root, "node_scheduler.yaml"))
	_, identity, err := loadQueueDeployment(filepath.Join(root, "queue.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if identity.bootID == ([16]byte{}) || identity.configDigest == ([32]byte{}) {
		t.Fatal("missing boot ID or digest")
	}
	t.Setenv("PHEROMONE_NODE_CONFIG", "")
	if _, _, err := loadQueueDeployment(filepath.Join(root, "queue.yaml")); err == nil {
		t.Fatal("accepted missing deployment manifest")
	}
}

// TestControlSharedMemorySurvivesInstanceClose 验证关闭实例后控制共享内存仍可重开。
// 参数：t 为测试上下文，用于断言及清理。
func TestControlSharedMemorySurvivesInstanceClose(t *testing.T) {
	name := fmt.Sprintf("/pheromone-control-test-%d", os.Getpid())
	cfg := config.QueueInstanceConfig{
		LockPath: filepath.Join(t.TempDir(), "queue.lock"), ControlSHMName: name, ABIVersion: controlABIVersion,
	}
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	const size = 4096
	instance, err := openQueueInstance(cfg, identity, size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unlinkSharedMemory(name); err != nil {
			t.Error(err)
		}
	})
	defer instance.close()
	instance.control.data[controlHeaderSize] = 42
	if second, err := openQueueInstance(cfg, identity, size); !errors.Is(err, syscall.EWOULDBLOCK) {
		if second != nil {
			_ = second.close()
		}
		t.Fatalf("second instance lock: %v", err)
	}
	if err := instance.close(); err != nil {
		t.Fatal(err)
	}
	different := identity
	different.configDigest[0]++
	_, err = openQueueInstance(cfg, different, size)
	var recoveryErr *Error
	if !errors.As(err, &recoveryErr) || recoveryErr.Code != CodeQueueRecoveryFailed {
		t.Fatalf("unexpected mismatched configuration result: %v", err)
	}
	reopened, err := openQueueInstance(cfg, identity, size)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.control.data[controlHeaderSize]; got != 42 {
		t.Errorf("persisted payload = %d, want 42", got)
	}
	reopened.control.data[24] ^= 1
	if err := reopened.close(); err != nil {
		t.Fatal(err)
	}
	_, err = openQueueInstance(cfg, identity, size)
	if !errors.As(err, &recoveryErr) || recoveryErr.Code != CodeQueueRecoveryFailed {
		t.Fatalf("accepted corrupted Control SHM header: %v", err)
	}
}

// TestQueueInstanceRecoveryAfterSIGKILL 验证强制终止后 Queue 实例恢复。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueInstanceRecoveryAfterSIGKILL(t *testing.T) {
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	cfg := config.QueueInstanceConfig{
		LockPath:       filepath.Join(t.TempDir(), "queue.lock"),
		ControlSHMName: fmt.Sprintf("/pheromone-crash-test-%d", os.Getpid()),
		ABIVersion:     controlABIVersion,
	}
	t.Cleanup(func() {
		if err := unlinkSharedMemory(cfg.ControlSHMName); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQueueInstanceCrashChild$")
	cmd.Env = append(os.Environ(),
		"PHEROMONE_QUEUE_TEST_LOCK="+cfg.LockPath,
		"PHEROMONE_QUEUE_TEST_SHM="+cfg.ControlSHMName,
	)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("child readiness = %q, %v", line, err)
	}
	if instance, err := openQueueInstance(cfg, identity, 4096); !errors.Is(err, syscall.EWOULDBLOCK) {
		if instance != nil {
			_ = instance.close()
		}
		t.Fatalf("live child lock: %v", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("unexpected child exit: %v", cmd.ProcessState)
	}
	recovered, err := openQueueInstance(cfg, identity, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.close()
	if got := recovered.control.data[controlHeaderSize]; got != 73 {
		t.Fatalf("recovered payload = %d, want 73", got)
	}
}

// TestQueueInstanceCrashChild 在子进程中构造供恢复测试使用的实例。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueInstanceCrashChild(t *testing.T) {
	name := os.Getenv("PHEROMONE_QUEUE_TEST_SHM")
	if name == "" {
		t.Skip("subprocess entry point")
	}
	cfg := config.QueueInstanceConfig{
		LockPath:       os.Getenv("PHEROMONE_QUEUE_TEST_LOCK"),
		ControlSHMName: name,
		ABIVersion:     controlABIVersion,
	}
	identity := controlIdentity{bootID: [16]byte{1}, configDigest: [32]byte{2}}
	instance, err := openQueueInstance(cfg, identity, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.close()
	instance.control.data[controlHeaderSize] = 73
	fmt.Println("ready")
	time.Sleep(time.Hour)
}

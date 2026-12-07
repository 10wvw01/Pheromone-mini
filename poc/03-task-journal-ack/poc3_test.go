//go:build linux

package taskjournal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

func newTestJournal(t *testing.T, capacity uint32) (*Journal, string) {
	t.Helper()
	name := fmt.Sprintf("/poc3_j_%d_%d", os.Getpid(), time.Now().UnixNano())
	j, err := OpenOrCreate(name, capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close(); _ = j.Unlink() })
	return j, name
}

func newTestQueue(t *testing.T, prefix string, capacity uint32) (*shmqueue.Queue, string) {
	t.Helper()
	name := fmt.Sprintf("/%s_%d_%d", prefix, os.Getpid(), time.Now().UnixNano())
	q, err := shmqueue.CreateQueue(name, capacity, 512)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close(); _ = shmqueue.UnlinkQueue(name) })
	return q, name
}

func testTask(id string) Task {
	return Task{TaskID: id, SourceProcessInstanceID: "proc-source-1", FuncName: "function-b", SOName: "libdemo.so", DataRef: "opaque-shm-address-123"}
}

func TestProcessHelper(t *testing.T) {
	role := os.Getenv("POC3_ROLE")
	if role == "" {
		return
	}
	switch role {
	case "journal-hold":
		j, err := Open(os.Getenv("POC3_JOURNAL"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(50)
		}
		_ = j
		fmt.Fprintln(os.Stdout, "JOURNAL_READY")
		select {}
	case "journal-crash-update":
		j, err := Open(os.Getenv("POC3_JOURNAL"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(51)
		}
		taskID := os.Getenv("POC3_TASK_ID")
		err = j.region.WithLock(func(mem []byte) error {
			for i := uint32(0); i < j.capacity; i++ {
				rec, active, ok, err := readPair(mem, i)
				if err != nil {
					return err
				}
				if !ok || rec.Task.TaskID != taskID {
					continue
				}
				off := j.pairOffset(i, 1-active)
				binary.LittleEndian.PutUint32(mem[off:off+4], slotWriting)
				binary.LittleEndian.PutUint32(mem[off+4:off+8], 150)
				copy(mem[off+recordSlotHeader:off+recordSlotHeader+20], []byte("partial-uncommitted-write"))
				fmt.Fprintln(os.Stdout, "JOURNAL_WRITING")
				select {}
			}
			return ErrTaskNotFound
		})
		fmt.Fprintln(os.Stderr, err)
		os.Exit(52)
	case "journal-producer":
		j, err := Open(os.Getenv("POC3_JOURNAL"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(57)
		}
		producer := os.Getenv("POC3_PRODUCER")
		count, _ := strconv.Atoi(os.Getenv("POC3_COUNT"))
		for i := 0; i < count; i++ {
			task := testTask("mp-" + producer + "-" + strconv.Itoa(i))
			if _, _, err := j.Create(task); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(58)
			}
		}
		_ = j.Close()
		os.Exit(0)
	case "business-hold":
		fmt.Fprintln(os.Stdout, "BUSINESS_READY")
		select {}
	case "lease-hold":
		q, err := shmqueue.OpenQueue(os.Getenv("POC3_QUEUE"))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(53)
		}
		token, err := shmqueue.NewLeaseToken()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(54)
		}
		lease, err := q.Lease(token, 100*time.Millisecond)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(55)
		}
		fmt.Fprintf(os.Stdout, "LEASED %d\n", lease.Sequence)
		select {}
	default:
		fmt.Fprintln(os.Stderr, "unknown helper role", role)
		os.Exit(56)
	}
}

func startHelper(t *testing.T, role string, env ...string) (*exec.Cmd, *bufio.Scanner) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessHelper$")
	cmd.Env = append(os.Environ(), append([]string{"POC3_ROLE=" + role}, env...)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd, bufio.NewScanner(stdout)
}

func waitLine(t *testing.T, scanner *bufio.Scanner, prefix string) string {
	t.Helper()
	ch := make(chan string, 1)
	go func() {
		if scanner.Scan() {
			ch <- scanner.Text()
		} else {
			ch <- ""
		}
	}()
	select {
	case line := <-ch:
		if !strings.HasPrefix(line, prefix) {
			t.Fatalf("helper line=%q want prefix=%q", line, prefix)
		}
		return line
	case <-time.After(3 * time.Second):
		t.Fatal("helper readiness timeout")
		return ""
	}
}

func killHelper(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
}

func TestJournalCreateIdempotencyAndConflict(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	task := testTask("task-duplicate")
	first, created, err := j.Create(task)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}
	second, created, err := j.Create(task)
	if err != nil || created || second.Version != first.Version {
		t.Fatalf("duplicate create: %+v created=%v err=%v", second, created, err)
	}
	changed := task
	changed.DataRef = "different-address"
	if _, _, err := j.Create(changed); !errors.Is(err, ErrTaskIDConflict) {
		t.Fatalf("conflict error=%v", err)
	}
}

func TestJournalMultiProcessConcurrentCreate(t *testing.T) {
	j, name := newTestJournal(t, 512)
	const producers, each = 4, 100
	cmds := make([]*exec.Cmd, 0, producers)
	for p := 0; p < producers; p++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestProcessHelper$")
		cmd.Env = append(os.Environ(), "POC3_ROLE=journal-producer", "POC3_JOURNAL="+name, "POC3_PRODUCER="+strconv.Itoa(p), "POC3_COUNT="+strconv.Itoa(each))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	for _, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	records, err := j.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != producers*each {
		t.Fatalf("journal record count=%d want=%d", len(records), producers*each)
	}
}

func TestJournalConfigMismatch(t *testing.T) {
	j, name := newTestJournal(t, 4)
	if _, err := OpenOrCreate(name, 8); !errors.Is(err, ErrJournalConfigMismatch) {
		t.Fatalf("config mismatch error=%v", err)
	}
	_ = j
}

func TestJournalFull(t *testing.T) {
	j, _ := newTestJournal(t, 1)
	if _, _, err := j.Create(testTask("one")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := j.Create(testTask("two")); !errors.Is(err, ErrJournalFull) {
		t.Fatalf("got %v", err)
	}
}

func TestJournalTransitionCASAndStateMachine(t *testing.T) {
	j, _ := newTestJournal(t, 4)
	task := testTask("task-state")
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, InputQueued, NodePending, nil); !errors.Is(err, ErrStateConflict) {
		t.Fatalf("expected state conflict, got %v", err)
	}
	if _, err := j.Transition(task.TaskID, Created, Completed, nil); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("expected illegal transition, got %v", err)
	}
}

func TestJournalCopyOnWriteSurvivesInterruptedUpdate(t *testing.T) {
	j, name := newTestJournal(t, 4)
	task := testTask("task-cow")
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, Created, LocalAccepted, func(r *Record) { r.TargetProcessInstanceID = "proc-1" }); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "journal-crash-update", "POC3_JOURNAL="+name, "POC3_TASK_ID="+task.TaskID)
	waitLine(t, scanner, "JOURNAL_WRITING")
	killHelper(t, cmd)
	rec, err := j.Get(task.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != LocalAccepted || rec.Version != 2 || rec.TargetProcessInstanceID != "proc-1" {
		t.Fatalf("old committed version lost: %+v", rec)
	}
}

func TestJournalSurvivesNodeProcessRestart(t *testing.T) {
	j, name := newTestJournal(t, 8)
	task := testTask("task-node-restart")
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, Created, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "journal-hold", "POC3_JOURNAL="+name)
	waitLine(t, scanner, "JOURNAL_READY")
	killHelper(t, cmd)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j2, err := Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer j2.Close()
	rec, err := j2.Get(task.TaskID)
	if err != nil || rec.State != NodePending {
		t.Fatalf("reopen got=%+v err=%v", rec, err)
	}
	pending, err := j2.Recoverable()
	if err != nil || len(pending) != 1 || pending[0].Task.TaskID != task.TaskID {
		t.Fatalf("recoverable=%+v err=%v", pending, err)
	}
}

func TestDispatchLocalRegistersBeforePoolEnqueue(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	task := testTask("task-local-first")
	pool := PoolFunc(func(got Task) error {
		rec, err := j.Get(got.TaskID)
		if err != nil {
			return err
		}
		if rec.State != Created {
			return fmt.Errorf("Pool called before Journal create: state=%s", rec.State)
		}
		return nil
	})
	rec, err := DispatchLocal(j, task, "proc-local-1", pool)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != LocalAccepted || rec.TargetProcessInstanceID != "proc-local-1" {
		t.Fatalf("record=%+v", rec)
	}
}

func TestLocalPoolFailureLeavesJournalForRemoteFallback(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	input, _ := newTestQueue(t, "poc3_input", 8)
	task := testTask("task-fallback")
	noCapacity := errors.New("no local capacity")
	if _, err := DispatchLocal(j, task, "proc-source-1", PoolFunc(func(Task) error { return noCapacity })); !errors.Is(err, noCapacity) {
		t.Fatalf("got %v", err)
	}
	rec, err := j.Get(task.TaskID)
	if err != nil || rec.State != Created {
		t.Fatalf("journal state=%s err=%v", rec.State, err)
	}
	rec, err = SubmitInput(j, input, task, time.Second)
	if err != nil || rec.State != InputQueued {
		t.Fatalf("submit input record=%+v err=%v", rec, err)
	}
}

func TestInputLeaseJournalThenAck(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	input, _ := newTestQueue(t, "poc3_input", 8)
	task := testTask("task-input-ack")
	if _, err := SubmitInput(j, input, task, time.Second); err != nil {
		t.Fatal(err)
	}
	token, _ := shmqueue.NewLeaseToken()
	lease, err := input.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := HandleInputLease(j, input, lease, token)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != NodePending {
		t.Fatalf("state=%s", rec.State)
	}
	if _, err := input.Read(); !errors.Is(err, shmqueue.ErrEmpty) {
		t.Fatalf("input should be acked, got %v", err)
	}
}

func TestInputLeaseRedeliveryAfterNodeCrashIsDeduped(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	input, _ := newTestQueue(t, "poc3_input", 8)
	task := testTask("task-input-redelivery")
	if _, err := SubmitInput(j, input, task, time.Second); err != nil {
		t.Fatal(err)
	}
	token1, _ := shmqueue.NewLeaseToken()
	lease1, err := input.Lease(token1, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, InputQueued, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	// Simulate Node Scheduler death after Journal handoff but before Input ACK.
	time.Sleep(60 * time.Millisecond)
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := input.Lease(token2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if lease2.Sequence != lease1.Sequence || string(lease2.Payload) != string(lease1.Payload) {
		t.Fatal("lease was not redelivered")
	}
	rec, err := HandleInputLease(j, input, lease2, token2)
	if err != nil || rec.State != NodePending {
		t.Fatalf("record=%+v err=%v", rec, err)
	}
	list, err := j.List()
	if err != nil || len(list) != 1 {
		t.Fatalf("journal records=%d err=%v", len(list), err)
	}
}

func prepareOutputTask(t *testing.T, j *Journal, output *shmqueue.Queue, task Task, target string) Record {
	t.Helper()
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, Created, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	rec, err := DispatchOutput(j, output, task.TaskID, target, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != OutputQueued {
		t.Fatalf("output state=%s", rec.State)
	}
	return rec
}

func TestOutputAdmissionAckBeforeQueueAckPreventsDuplicateEnqueue(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	output, _ := newTestQueue(t, "poc3_output", 8)
	task := testTask("task-output-dedupe")
	prepareOutputTask(t, j, output, task, "proc-target-1")
	token1, _ := shmqueue.NewLeaseToken()
	lease1, err := output.Lease(token1, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	var enqueues atomic.Int32
	if err := (PoolFunc(func(Task) error { enqueues.Add(1); return nil })).TryEnqueue(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, OutputQueued, Accepted, func(r *Record) { r.TargetProcessInstanceID = "proc-target-1" }); err != nil {
		t.Fatal(err)
	}
	// Simulate crash after durable Admission ACK but before queue ACK.
	time.Sleep(60 * time.Millisecond)
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := output.Lease(token2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if lease2.Sequence != lease1.Sequence {
		t.Fatal("unexpected delivery sequence")
	}
	result, err := HandleOutputLease(j, output, lease2, token2, "proc-target-1", PoolFunc(func(Task) error { enqueues.Add(1); return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Duplicate || !result.Accepted || enqueues.Load() != 1 {
		t.Fatalf("result=%+v enqueue_count=%d", result, enqueues.Load())
	}
}

func TestResumeOutputAfterUncertainQueueCommitUsesTaskIDDedupe(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	output, _ := newTestQueue(t, "poc3_resume_output", 8)
	task := testTask("task-resume-output")
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(task.TaskID, Created, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	rec, err := j.Transition(task.TaskID, NodePending, OutputPending, func(r *Record) { r.TargetProcessInstanceID = "proc-target-resume" })
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := EncodeTask(rec.Task)
	if err := output.Write(payload, time.Second); err != nil {
		t.Fatal(err)
	}
	// Simulate Node Scheduler crash after first queue commit but before OUTPUT_QUEUED.
	if _, err := ResumeOutput(j, output, task.TaskID, time.Second); err != nil {
		t.Fatal(err)
	}
	var enqueues atomic.Int32
	for i := 0; i < 2; i++ {
		token, _ := shmqueue.NewLeaseToken()
		lease, err := output.Lease(token, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := HandleOutputLease(j, output, lease, token, "proc-target-resume", PoolFunc(func(Task) error { enqueues.Add(1); return nil })); err != nil {
			t.Fatal(err)
		}
	}
	if enqueues.Load() != 1 {
		t.Fatalf("duplicate delivery enqueued %d times", enqueues.Load())
	}
}

func TestPoolRejectsOutputAndNodeCanRetryAnotherTarget(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	output, _ := newTestQueue(t, "poc3_reject_output", 8)
	task := testTask("task-reject-output")
	prepareOutputTask(t, j, output, task, "proc-target-full")
	token, _ := shmqueue.NewLeaseToken()
	lease, err := output.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	noCapacity := errors.New("target pool full")
	if _, err := HandleOutputLease(j, output, lease, token, "proc-target-full", PoolFunc(func(Task) error { return noCapacity })); !errors.Is(err, noCapacity) {
		t.Fatalf("got %v", err)
	}
	rec, err := j.Get(task.TaskID)
	if err != nil || rec.State != NodePending {
		t.Fatalf("after reject record=%+v err=%v", rec, err)
	}
	rec, err = DispatchOutput(j, output, task.TaskID, "proc-target-next", time.Second)
	if err != nil || rec.State != OutputQueued {
		t.Fatalf("retry dispatch=%+v err=%v", rec, err)
	}
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := output.Lease(token2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	result, err := HandleOutputLease(j, output, lease2, token2, "proc-target-next", PoolFunc(func(Task) error { return nil }))
	if err != nil || !result.Accepted {
		t.Fatalf("second target admission=%+v err=%v", result, err)
	}
}

func TestAtLeastOnceAllowsDuplicateIfProcessDiesBeforeAdmissionJournalCommit(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	output, _ := newTestQueue(t, "poc3_output", 8)
	task := testTask("task-at-least-once")
	prepareOutputTask(t, j, output, task, "proc-target-1")
	token1, _ := shmqueue.NewLeaseToken()
	lease1, err := output.Lease(token1, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	var enqueues atomic.Int32
	// The Pool accepted the task, but the process died before recording ACCEPTED.
	if err := (PoolFunc(func(Task) error { enqueues.Add(1); return nil })).TryEnqueue(task); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := output.Lease(token2, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if lease2.Sequence != lease1.Sequence {
		t.Fatal("unexpected delivery sequence")
	}
	result, err := HandleOutputLease(j, output, lease2, token2, "proc-target-1", PoolFunc(func(Task) error { enqueues.Add(1); return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Accepted || enqueues.Load() != 2 {
		t.Fatalf("expected at-least-once duplicate, result=%+v enqueues=%d", result, enqueues.Load())
	}
}

func TestWorkerLifecycleAndBusinessProcessRecovery(t *testing.T) {
	j, _ := newTestJournal(t, 16)
	completedTask := testTask("task-completed")
	if _, err := DispatchLocal(j, completedTask, "proc-worker-1", PoolFunc(func(Task) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if _, err := WorkerStarted(j, completedTask.TaskID, "proc-worker-1"); err != nil {
		t.Fatal(err)
	}
	completed, err := WorkerCompleted(j, completedTask.TaskID)
	if err != nil || completed.State != Completed || completed.ExecutionAttempt != 1 {
		t.Fatalf("completed=%+v err=%v", completed, err)
	}

	unfinishedTask := testTask("task-recover-local")
	if _, err := DispatchLocal(j, unfinishedTask, "proc-worker-1", PoolFunc(func(Task) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if _, err := WorkerStarted(j, unfinishedTask.TaskID, "proc-worker-1"); err != nil {
		t.Fatal(err)
	}
	recovered, err := RecoverProcess(j, "proc-worker-1", "process exited")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range recovered {
		if r.Task.TaskID == unfinishedTask.TaskID && r.State == RetryPending {
			found = true
		}
	}
	if !found {
		t.Fatalf("unfinished local task not recovered: %+v", recovered)
	}
	stillCompleted, err := j.Get(completedTask.TaskID)
	if err != nil || stillCompleted.State != Completed {
		t.Fatalf("completed task was reactivated: %+v err=%v", stillCompleted, err)
	}
}

func TestBusinessProcessKillRecoversLocalAndRemoteInFlightTasks(t *testing.T) {
	j, _ := newTestJournal(t, 16)
	localTask := testTask("task-killed-local")
	if _, err := DispatchLocal(j, localTask, "business-instance-77", PoolFunc(func(Task) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if _, err := WorkerStarted(j, localTask.TaskID, "business-instance-77"); err != nil {
		t.Fatal(err)
	}
	remoteTask := testTask("task-killed-remote")
	if _, _, err := j.Create(remoteTask); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(remoteTask.TaskID, Created, NodePending, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(remoteTask.TaskID, NodePending, OutputPending, func(r *Record) { r.TargetProcessInstanceID = "business-instance-77" }); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Transition(remoteTask.TaskID, OutputPending, OutputQueued, nil); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "business-hold")
	waitLine(t, scanner, "BUSINESS_READY")
	killHelper(t, cmd)
	recovered, err := RecoverProcess(j, "business-instance-77", "business process killed")
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 2 {
		t.Fatalf("recovered=%+v", recovered)
	}
	for _, rec := range recovered {
		if rec.State != RetryPending {
			t.Fatalf("state not RETRY_PENDING: %+v", rec)
		}
	}
}

func TestRemoteWorkerStartedAndFailed(t *testing.T) {
	j, _ := newTestJournal(t, 8)
	output, _ := newTestQueue(t, "poc3_output", 8)
	task := testTask("task-worker-failed")
	prepareOutputTask(t, j, output, task, "proc-target-2")
	token, _ := shmqueue.NewLeaseToken()
	lease, err := output.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	result, err := HandleOutputLease(j, output, lease, token, "proc-target-2", PoolFunc(func(Task) error { return nil }))
	if err != nil || !result.Accepted {
		t.Fatalf("admission=%+v err=%v", result, err)
	}
	if _, err := WorkerStarted(j, task.TaskID, "proc-target-2"); err != nil {
		t.Fatal(err)
	}
	failed, err := WorkerFailed(j, task.TaskID, errors.New("business error"))
	if err != nil || failed.State != Failed || failed.LastError != "business error" {
		t.Fatalf("failed=%+v err=%v", failed, err)
	}
}

func TestQueueLeaseAckNackAndExpiry(t *testing.T) {
	q, _ := newTestQueue(t, "poc3_lease", 4)
	if err := q.Write([]byte("lease-payload"), time.Second); err != nil {
		t.Fatal(err)
	}
	token1, _ := shmqueue.NewLeaseToken()
	lease1, err := q.Lease(token1, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if string(lease1.Payload) != "lease-payload" {
		t.Fatalf("payload=%q", lease1.Payload)
	}
	if _, err := q.Read(); !errors.Is(err, shmqueue.ErrLeased) {
		t.Fatalf("Read while leased: %v", err)
	}
	wrong, _ := shmqueue.NewLeaseToken()
	if err := q.Ack(wrong, lease1.Sequence); !errors.Is(err, shmqueue.ErrInvalidLease) {
		t.Fatalf("wrong token ack: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := q.Ack(token1, lease1.Sequence); !errors.Is(err, shmqueue.ErrLeaseExpired) {
		t.Fatalf("expired ack: %v", err)
	}
	token2, _ := shmqueue.NewLeaseToken()
	lease2, err := q.Lease(token2, time.Second)
	if err != nil || string(lease2.Payload) != "lease-payload" {
		t.Fatalf("redelivery=%+v err=%v", lease2, err)
	}
	if err := q.Nack(token2, lease2.Sequence); err != nil {
		t.Fatal(err)
	}
	token3, _ := shmqueue.NewLeaseToken()
	lease3, err := q.Lease(token3, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Ack(token3, lease3.Sequence); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Read(); !errors.Is(err, shmqueue.ErrEmpty) {
		t.Fatalf("queue not empty after ACK: %v", err)
	}
}

func TestLeaseExpiresAfterConsumerProcessCrash(t *testing.T) {
	q, name := newTestQueue(t, "poc3_crashlease", 4)
	if err := q.Write([]byte("recover-after-kill"), time.Second); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "lease-hold", "POC3_QUEUE="+name)
	waitLine(t, scanner, "LEASED ")
	killHelper(t, cmd)
	time.Sleep(120 * time.Millisecond)
	token, _ := shmqueue.NewLeaseToken()
	lease, err := q.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(lease.Payload) != "recover-after-kill" {
		t.Fatalf("payload=%q", lease.Payload)
	}
	if err := q.Ack(token, lease.Sequence); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverableIncludesPendingButNotTerminalOrRunning(t *testing.T) {
	j, _ := newTestJournal(t, 16)
	states := []struct {
		id    string
		state State
	}{
		{"created", Created}, {"input", InputQueued}, {"node", NodePending}, {"outpending", OutputPending}, {"outqueued", OutputQueued}, {"retry", RetryPending}, {"local", LocalAccepted}, {"running", Running}, {"done", Completed}, {"failed", Failed},
	}
	for _, item := range states {
		task := testTask("task-" + item.id)
		if _, _, err := j.Create(task); err != nil {
			t.Fatal(err)
		}
		if item.state != Created {
			// Build valid intermediate transitions for each supported state.
			switch item.state {
			case InputQueued:
				_, _ = j.Transition(task.TaskID, Created, InputQueued, nil)
			case NodePending:
				_, _ = j.Transition(task.TaskID, Created, NodePending, nil)
			case OutputPending:
				_, _ = j.Transition(task.TaskID, Created, NodePending, nil)
				_, _ = j.Transition(task.TaskID, NodePending, OutputPending, nil)
			case OutputQueued:
				_, _ = j.Transition(task.TaskID, Created, NodePending, nil)
				_, _ = j.Transition(task.TaskID, NodePending, OutputPending, nil)
				_, _ = j.Transition(task.TaskID, OutputPending, OutputQueued, nil)
			case RetryPending:
				_, _ = j.Transition(task.TaskID, Created, LocalAccepted, nil)
				_, _ = j.Transition(task.TaskID, LocalAccepted, RetryPending, nil)
			case LocalAccepted:
				_, _ = j.Transition(task.TaskID, Created, LocalAccepted, nil)
			case Running:
				_, _ = j.Transition(task.TaskID, Created, LocalAccepted, nil)
				_, _ = j.Transition(task.TaskID, LocalAccepted, Running, nil)
			case Completed:
				_, _ = j.Transition(task.TaskID, Created, LocalAccepted, nil)
				_, _ = j.Transition(task.TaskID, LocalAccepted, Running, nil)
				_, _ = j.Transition(task.TaskID, Running, Completed, nil)
			case Failed:
				_, _ = j.Transition(task.TaskID, Created, LocalAccepted, nil)
				_, _ = j.Transition(task.TaskID, LocalAccepted, Running, nil)
				_, _ = j.Transition(task.TaskID, Running, Failed, nil)
			}
		}
	}
	records, err := j.Recoverable()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 6 {
		t.Fatalf("recoverable count=%d records=%+v", len(records), records)
	}
}

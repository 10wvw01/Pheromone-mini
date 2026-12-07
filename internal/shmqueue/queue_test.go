//go:build linux

package shmqueue

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestQueue(t *testing.T, capacity, maxBytes uint32) (*Queue, string) {
	t.Helper()
	name := fmt.Sprintf("/poc1_%d_%d", os.Getpid(), time.Now().UnixNano())
	q, err := CreateQueue(name, capacity, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close(); _ = UnlinkQueue(name) })
	return q, name
}

func TestProcessHelper(t *testing.T) {
	role := os.Getenv("POC1_ROLE")
	if role == "" {
		return
	}
	name := os.Getenv("POC1_NAME")
	if role == "create-hold" {
		created, err := CreateQueue(name, 8, 128)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(26)
		}
		if err := created.Write([]byte("survives-owner"), time.Second); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(27)
		}
		fmt.Fprintln(os.Stdout, "READY_FOR_KILL")
		select {}
	}
	q, err := OpenQueue(name)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(20)
	}
	switch role {
	case "producer":
		producer, _ := strconv.Atoi(os.Getenv("POC1_PRODUCER"))
		count, _ := strconv.Atoi(os.Getenv("POC1_COUNT"))
		for i := 0; i < count; i++ {
			msg := fmt.Sprintf("%d:%d", producer, i)
			if err := q.Write([]byte(msg), 5*time.Second); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(21)
			}
		}
		_ = q.Close()
		os.Exit(0)
	case "consumer":
		count, _ := strconv.Atoi(os.Getenv("POC1_COUNT"))
		for i := 0; i < count; i++ {
			deadline := time.Now().Add(10 * time.Second)
			for {
				msg, err := q.Read()
				if err == nil {
					want := fmt.Sprintf("seq-%04d", i)
					if string(msg) != want {
						fmt.Fprintf(os.Stderr, "out of order/corrupt: got %q want %q\n", msg, want)
						os.Exit(29)
					}
					break
				}
				if err != ErrEmpty {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(22)
				}
				if time.Now().After(deadline) {
					fmt.Fprintln(os.Stderr, "consumer timeout")
					os.Exit(23)
				}
				time.Sleep(time.Millisecond)
			}
		}
		fmt.Fprintln(os.Stdout, "CONSUMED")
		_ = q.Close()
		os.Exit(0)
	case "lock-probe":
		fmt.Fprintln(os.Stdout, "TRYING_LOCK")
		if err := q.lock(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(30)
		}
		fmt.Fprintln(os.Stdout, "LOCK_ACQUIRED")
		_ = q.unlock()
		_ = q.Close()
		os.Exit(0)
	case "crash-writing", "crash-ready":
		stage := "writing"
		if role == "crash-ready" {
			stage = "ready"
		}
		_ = q.CrashWriteHold([]byte("interrupted"), stage)
		os.Exit(24)
	case "crash-reading":
		_ = q.CrashReadHold()
		os.Exit(25)
	default:
		fmt.Fprintln(os.Stderr, "unknown role", role)
		os.Exit(28)
	}
}

func startHelper(t *testing.T, role, name string, extra ...string) (*exec.Cmd, *bufio.Scanner) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessHelper$")
	env := append(os.Environ(), "POC1_ROLE="+role, "POC1_NAME="+name)
	env = append(env, extra...)
	cmd.Env = env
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

func waitHelperReady(t *testing.T, scanner *bufio.Scanner) {
	t.Helper()
	ch := make(chan bool, 1)
	go func() { ch <- scanner.Scan() && strings.TrimSpace(scanner.Text()) == "READY_FOR_KILL" }()
	select {
	case ok := <-ch:
		if !ok {
			t.Fatal("helper did not reach kill point")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("helper did not signal ready")
	}
}

func killHelper(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
}

func TestMPSC_MultipleProcessesOneConsumer(t *testing.T) {
	const producers = 4
	const each = 250
	q, name := newTestQueue(t, 32, 128)
	cmds := make([]*exec.Cmd, 0, producers)
	for p := 0; p < producers; p++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestProcessHelper$")
		cmd.Env = append(os.Environ(), "POC1_ROLE=producer", "POC1_NAME="+name, "POC1_PRODUCER="+strconv.Itoa(p), "POC1_COUNT="+strconv.Itoa(each))
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	seen := make(map[string]bool, producers*each)
	deadline := time.Now().Add(15 * time.Second)
	for len(seen) < producers*each && time.Now().Before(deadline) {
		msg, err := q.Read()
		if err == ErrEmpty {
			time.Sleep(500 * time.Microsecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		key := string(msg)
		if seen[key] {
			t.Fatalf("duplicate message: %s", key)
		}
		seen[key] = true
	}
	if len(seen) != producers*each {
		t.Fatalf("received %d/%d messages", len(seen), producers*each)
	}
	for _, cmd := range cmds {
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSPSC_OneProducerOneConsumer(t *testing.T) {
	const count = 500
	q, name := newTestQueue(t, 16, 128)
	cmd, scanner := startHelper(t, "consumer", name, "POC1_COUNT="+strconv.Itoa(count))
	for i := 0; i < count; i++ {
		msg := fmt.Sprintf("seq-%04d", i)
		if err := q.Write([]byte(msg), 5*time.Second); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if !scanner.Scan() || strings.TrimSpace(scanner.Text()) != "CONSUMED" {
		t.Fatal("consumer did not finish")
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestBoundedQueueWriteTimeout(t *testing.T) {
	q, _ := newTestQueue(t, 2, 32)
	if err := q.Write([]byte("one"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := q.Write([]byte("two"), time.Second); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	err := q.Write([]byte("three"), 35*time.Millisecond)
	elapsed := time.Since(started)
	if err != ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
	if elapsed < 30*time.Millisecond || elapsed > time.Second {
		t.Fatalf("unexpected timeout duration: %v", elapsed)
	}
	if got, err := q.Read(); err != nil || string(got) != "one" {
		t.Fatalf("read after full: %q %v", got, err)
	}
	if err := q.Write([]byte("three"), time.Second); err != nil {
		t.Fatalf("write after freeing slot: %v", err)
	}
}

func TestProducerCrashDuringWriteRecovery(t *testing.T) {
	for _, role := range []string{"crash-writing", "crash-ready"} {
		t.Run(role, func(t *testing.T) {
			q, name := newTestQueue(t, 8, 128)
			cmd, scanner := startHelper(t, role, name)
			waitHelperReady(t, scanner)
			killHelper(t, cmd)
			if err := q.Recover(); err != nil {
				t.Fatal(err)
			}
			if err := q.Write([]byte("after-recovery"), time.Second); err != nil {
				t.Fatal(err)
			}
			got, err := q.Read()
			if err != nil {
				t.Fatal(err)
			}
			expected := "after-recovery"
			if role == "crash-ready" {
				expected = "interrupted"
				if got2, err := q.Read(); err != nil || string(got2) != "after-recovery" {
					t.Fatalf("second message got %q err=%v", got2, err)
				}
			}
			if string(got) != expected {
				t.Fatalf("got %q want %q", got, expected)
			}
			if q.Recoveries() == 0 {
				t.Fatal("expected recovery counter > 0")
			}
		})
	}
}

func TestConsumerCrashAfterLeaseRecovery(t *testing.T) {
	q, name := newTestQueue(t, 8, 128)
	if err := q.Write([]byte("must-be-visible-again"), time.Second); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "crash-reading", name)
	waitHelperReady(t, scanner)
	killHelper(t, cmd)
	if err := q.Recover(); err != nil {
		t.Fatal(err)
	}
	got, err := q.Read()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "must-be-visible-again" {
		t.Fatalf("got %q", got)
	}
}

func TestSHMObjectSurvivesCreatorProcessExit(t *testing.T) {
	name := fmt.Sprintf("/poc1_owner_%d_%d", os.Getpid(), time.Now().UnixNano())
	cmd, scanner := startHelper(t, "create-hold", name)
	waitHelperReady(t, scanner)
	killHelper(t, cmd)
	q, err := OpenQueue(name)
	if err != nil {
		t.Fatalf("attach after creator killed: %v", err)
	}
	t.Cleanup(func() { _ = q.Close(); _ = UnlinkQueue(name) })
	got, err := q.Read()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "survives-owner" {
		t.Fatalf("got %q", got)
	}
}

func TestClosingOneHandleDoesNotReleaseAnotherHandleLock(t *testing.T) {
	q1, name := newTestQueue(t, 8, 64)
	q2, err := OpenQueue(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := q1.lock(); err != nil {
		t.Fatal(err)
	}
	cmd, scanner := startHelper(t, "lock-probe", name)
	if !scanner.Scan() || strings.TrimSpace(scanner.Text()) != "TRYING_LOCK" {
		t.Fatal("lock probe did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- q2.Close() }()
	acquired := make(chan bool, 1)
	go func() { acquired <- scanner.Scan() && strings.TrimSpace(scanner.Text()) == "LOCK_ACQUIRED" }()
	select {
	case ok := <-acquired:
		if ok {
			t.Fatal("child acquired fcntl lock while parent still holds it")
		}
	case <-time.After(50 * time.Millisecond):
	}
	if err := q1.unlock(); err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	select {
	case ok := <-acquired:
		if !ok {
			t.Fatal("child did not acquire lock after parent released it")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("child remained blocked after lock release")
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestSameProcessGoroutinesSerializedByLocalMutex(t *testing.T) {
	q, _ := newTestQueue(t, 512, 64)
	const workers = 8
	const each = 50
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				msg := fmt.Sprintf("%d-%d", id, i)
				if err := q.Write([]byte(msg), 5*time.Second); err != nil {
					t.Errorf("write: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	count := 0
	for {
		_, err := q.Read()
		if err == ErrEmpty {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != workers*each {
		t.Fatalf("got %d want %d", count, workers*each)
	}
}

func TestUnlinkRequiresAllLocalHandlesClosed(t *testing.T) {
	q, name := newTestQueue(t, 8, 64)
	if err := UnlinkQueue(name); err == nil {
		t.Fatal("expected unlink to fail while a local handle is open")
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := UnlinkQueue(name); err != nil {
		t.Fatalf("unlink after close: %v", err)
	}
}

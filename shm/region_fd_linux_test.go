package shm

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
)

// TestAnonymousMmap 验证匿名共享映射可使用。
// 参数：t 为测试上下文，用于断言及清理。
func TestAnonymousMmap(t *testing.T) {
	p, err := NewShmPoolMmap(PoolConfig{64, 8, 2, 4})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	s := NewDataSdk(p)
	r, err := s.Put(1, []byte("anonymous"), PutOptions{StoreOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Get(&r)
	if err != nil || string(b) != "anonymous" {
		t.Fatal(string(b), err)
	}
}

// Python creates one actual memfd and passes the same descriptor to three
// separately exec'd Go processes. No named file or inherited virtual address.
// TestMemfdAcrossExec 验证 memfd 支持跨 exec 访问同一共享池。
// 参数：t 为测试上下文，用于断言及清理。
func TestMemfdAcrossExec(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 required for memfd harness")
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	const script = `
import os, subprocess, sys
fd = os.memfd_create("shm-test", os.MFD_CLOEXEC)
def run(mode, token=""):
    env = dict(os.environ, SHM_TEST_MODE=mode, SHM_TEST_FD=str(fd), SHM_TEST_TOKEN=token)
    return subprocess.check_output([sys.argv[1], "-test.run=^TestMemfdHelper$"], env=env, pass_fds=(fd,), text=True, stderr=subprocess.STDOUT)
try:
    out = run("write")
    token = next(line[4:] for line in out.splitlines() if line.startswith("REF="))
    run("read", token)
    run("check", token)
finally:
    os.close(fd)
`
	cmd := exec.Command(python, "-c", script, bin)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("memfd subprocess: %v\n%s", err, output)
	}
}

// TestMemfdHelper 作为测试子进程校验共享数据。
// 参数：t 为测试上下文，用于断言及清理。
func TestMemfdHelper(t *testing.T) {
	mode := os.Getenv("SHM_TEST_MODE")
	if mode == "" {
		t.Skip("memfd subprocess only")
	}
	fd, err := strconv.Atoi(os.Getenv("SHM_TEST_FD"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := OpenShmPoolFD(PoolConfig{64, 8, 2, 4}, fd, mode == "write")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	s := NewDataSdk(p)
	if mode == "write" {
		r, err := s.Put(42, []byte("from another PID"), PutOptions{StoreOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("REF=" + r.String())
		return
	}
	r, err := ParseObjRef(os.Getenv("SHM_TEST_TOKEN"))
	if err != nil {
		t.Fatal(err)
	}
	if mode == "read" {
		idx, ok := p.PopBucket(r.Bucket)
		if !ok || idx != r.Slot {
			t.Fatal(idx, ok)
		}
		if err := s.Pin(&r); err != nil {
			t.Fatal(err)
		}
		b, err := s.Get(&r)
		if err != nil || string(b) != "from another PID" {
			t.Fatal(string(b), err)
		}
		s.Unpin(&r)
		if err := s.Consume(&r); err != nil {
			t.Fatal(err)
		}
	} else if state, gen, _, _, ok := p.SlotState(r.Slot); !ok || state != Free || gen != r.Gen+1 || p.Stats().FreeSlots != 8 {
		t.Fatal("cross-process reclaim failed", state, gen, p.Stats())
	}
}

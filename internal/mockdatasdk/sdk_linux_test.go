//go:build linux

package mockdatasdk

import (
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/shmqueue"
)

func TestSDKRetainsInputAndIdempotentOutput(t *testing.T) {
	s := &SDK{Namespace: fmt.Sprintf("sdk_%d_%d", os.Getpid(), time.Now().UnixNano())}
	name, err := Name(s.Namespace, "s1")
	if err != nil {
		t.Fatal(err)
	}
	defer shmqueue.UnlinkRegion(name)
	input := bytes.Repeat([]byte{0x5a}, InputSize)
	h, err := s.Write("s1", input)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Encode(contract.DataReadyEvent{SessionID: "s2", DataAddr: h}); err == nil {
		t.Fatal("wrong session accepted")
	}
	ref, err := s.Encode(contract.DataReadyEvent{SessionID: "s1", DataAddr: h})
	if err != nil {
		t.Fatal(err)
	}
	s.ReleaseHandle(h)
	if _, err := s.Encode(contract.DataReadyEvent{SessionID: "s1", DataAddr: h}); err == nil {
		t.Fatal("released handle accepted")
	}
	other := &SDK{Namespace: s.Namespace}
	task := contract.TaskEnvelope{SessionID: "s1", DataRef: ref}
	if r, err := other.Inspect("s1"); err != nil || r.Committed || r.InputBytes != InputSize {
		t.Fatalf("before consume: %+v %v", r, err)
	}
	for range 2 {
		if err := other.Consume(task); err != nil {
			t.Fatal(err)
		}
	}
	r, err := other.Inspect("s1")
	if err != nil || !r.Committed || r.OutputBytes != OutputSize {
		t.Fatalf("after consume: %+v %v", r, err)
	}
	task.DataRef = "/wrong"
	if err := other.Consume(task); err == nil {
		t.Fatal("wrong ref accepted")
	}
}

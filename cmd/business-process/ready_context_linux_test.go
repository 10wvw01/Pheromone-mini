//go:build linux

package main

import (
	"context"
	"testing"
)

func TestReadyContextGroups(t *testing.T) {
	for _, tc := range []struct {
		group, actor string
		continuous   bool
	}{
		{"E1", "control", false}, {"E2", "control", true},
		{"E3", "worker", false}, {"E4", "worker", true},
	} {
		spec, err := readySpec(tc.group)
		if err != nil || spec.actor != tc.actor || spec.continuous != tc.continuous {
			t.Fatalf("%s: %+v, %v", tc.group, spec, err)
		}
	}
	if _, err := readySpec("invalid"); err == nil {
		t.Fatal("invalid group accepted")
	}
	for _, mode := range []string{"native", "swap", "isolate"} {
		r := newReadyContext(mode)
		if r.validate(true, true) != nil || r.validate(false, true) == nil || r.validate(true, false) == nil {
			t.Fatalf("unexpected mode validation: %s", mode)
		}
	}
	if newReadyContext("invalid").validate(true, true) == nil {
		t.Fatal("invalid mode accepted")
	}
}

func TestReadyContextMailbox(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mailbox := make(chan func())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		job := <-mailbox
		job()
	}()
	got, err := readyJob(ctx, mailbox, func() (int, error) { return 42, nil })
	<-finished
	if got != 42 || err != nil {
		t.Fatalf("got %v, %v", got, err)
	}
	cancel()
	if _, err := readyJob(ctx, mailbox, func() (int, error) { return 0, nil }); err == nil {
		t.Fatal("canceled mailbox accepted")
	}
}

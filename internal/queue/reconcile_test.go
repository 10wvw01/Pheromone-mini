//go:build linux

package queue

import (
	"context"
	"testing"
	"time"
)

func TestCommittedWriteWithoutNotifyWakesExistingWatcher(t *testing.T) {
	socket, q1, q2 := testPaths(t)
	s, err := StartServer(socket, specs(q1, q2))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := openClientQueue(t, q1)
	sub, err := Subscribe(socket, q1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err := q.Write([]byte("committed-without-notify"), time.Second); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sub.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := q.Read()
	if err != nil || string(got) != "committed-without-notify" {
		t.Fatalf("got %q: %v", got, err)
	}
}

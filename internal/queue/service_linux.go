//go:build linux

package queue

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"

	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
)

// Run owns queue and journal lifetimes. Exit intentionally preserves POSIX
// objects so a new Queue Process can attach after a process crash.
func Run(ctx context.Context, c nodeconfig.Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.QueueSocket()), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(c.QueueSocket()+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("queue process already running: %w", err)
	}
	j, err := journal.OpenOrCreate(c.JournalName(), c.JournalCapacity)
	if err != nil {
		return err
	}
	defer j.Close()
	specs := []QueueSpec{{ID: "input", Name: c.InputName(), Capacity: c.QueueCapacity, MaxBytes: c.QueueMaxBytes}}
	for _, p := range c.Processes {
		specs = append(specs, QueueSpec{ID: "out:" + p, Name: c.OutputName(p), Capacity: c.QueueCapacity, MaxBytes: c.QueueMaxBytes})
	}
	s, err := StartServer(c.QueueSocket(), specs)
	if err != nil {
		return err
	}
	slog.Info("QUEUE_READY", "socket", c.QueueSocket(), "queues", len(specs))
	<-ctx.Done()
	return s.Close()
}

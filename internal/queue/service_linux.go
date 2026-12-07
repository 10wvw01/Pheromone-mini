//go:build linux

package queue

import (
	"context"
	"errors"
	"log/slog"

	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
)

// Run owns queue and journal lifetimes. Exit intentionally preserves POSIX
// objects so a new Queue Process can attach after a process crash.
func Run(ctx context.Context, c nodeconfig.Config) error {
	if err := c.Validate(); err != nil {
		return err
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
	return errors.Join(s.Close(), nil)
}

//go:build linux

package local

import (
	"errors"
	"fmt"
	"log/slog"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
)

// enqueue reserves a worker, but only the journal/admission owner can release
// the execution gate. No business code runs on an unconfirmed admission.
func (s *Service) enqueue(task contract.TaskEnvelope, delivery uint32) (chan bool, error) {
	gate := make(chan bool, 1)
	s.jobs.Add(1)
	_, err := s.router.enqueue(task, func() {
		defer s.jobs.Done()
		if !<-gate {
			return
		}
		s.runWorker(task, delivery)
	})
	if err != nil {
		s.jobs.Done()
		return nil, err
	}
	return gate, nil
}

func (s *Service) runWorker(task contract.TaskEnvelope, delivery uint32) {
	r, err := s.journal.Get(task.TaskID)
	if err != nil || r.TargetProcessID != s.id || r.TargetProcessInstanceID != s.instance ||
		r.DeliveryAttempt != delivery || (r.State != journal.LocalAccepted && r.State != journal.Accepted) {
		slog.Error("WORKER_START_FENCE", "task_id", task.TaskID, "error", err)
		return
	}
	r, err = s.journal.CompareAndSwap(r, journal.Running, func(r *journal.Record) { r.ExecutionAttempt++ })
	if err != nil {
		slog.Error("WORKER_START_FAILED", "task_id", task.TaskID, "error", err)
		return
	}
	executionErr := s.invoke(task)
	next := journal.Completed
	if executionErr != nil {
		next = journal.Failed
	}
	for i := 0; i < 4; i++ {
		latest, e := s.journal.Get(task.TaskID)
		if e != nil || latest.State != journal.Running || latest.TargetProcessInstanceID != s.instance ||
			latest.DeliveryAttempt != delivery || latest.ExecutionAttempt != r.ExecutionAttempt {
			slog.Error("WORKER_COMPLETION_FENCE", "task_id", task.TaskID, "error", e)
			return
		}
		_, e = s.journal.CompareAndSwap(latest, next, func(r *journal.Record) {
			if executionErr != nil {
				r.LastError = short(executionErr.Error())
			}
		})
		if e == nil {
			return
		}
		if !errors.Is(e, journal.ErrStateConflict) {
			slog.Error("WORKER_COMPLETION_FAILED", "task_id", task.TaskID, "error", e)
			return
		}
	}
	slog.Error("WORKER_COMPLETION_RETRY_EXHAUSTED", "task_id", task.TaskID)
}

func (s *Service) invoke(task contract.TaskEnvelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("worker panic: %v", recovered)
		}
	}()
	return s.execute(s.ctx, task)
}

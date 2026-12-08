//go:build linux

package local

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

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

func (s *Service) owns(r journal.Record, delivery uint32) bool {
	return r.TargetProcessID == s.id && r.TargetProcessInstanceID == s.instance && r.DeliveryAttempt == delivery
}

func (s *Service) runWorker(task contract.TaskEnvelope, delivery uint32) {
	var started journal.Record
	for s.ctx.Err() == nil {
		r, err := s.journal.Get(task.TaskID)
		if errors.Is(err, journal.ErrTaskNotFound) {
			return
		}
		if err == nil {
			if !s.owns(r, delivery) || (r.State != journal.LocalAccepted && r.State != journal.Accepted) {
				return
			}
			if r.ExecutionAttempt == math.MaxUint32 {
				_, err = s.journal.CompareAndSwap(r, journal.Failed, func(r *journal.Record) { r.LastError = "execution attempt counter exhausted" })
				if err == nil {
					return
				}
			} else {
				started, err = s.journal.CompareAndSwap(r, journal.Running, func(r *journal.Record) { r.ExecutionAttempt++ })
				if err == nil {
					break
				}
			}
		}
		slog.Warn("WORKER_START_RETRY", "task_id", task.TaskID, "error", err)
		if !s.pause() {
			return
		}
	}
	if started.State != journal.Running {
		return
	}
	executionErr := s.invoke(task)
	next := journal.Completed
	if executionErr != nil {
		next = journal.Failed
		if s.ctx.Err() != nil && errors.Is(executionErr, context.Canceled) {
			// Shutdown cancellation is infrastructure loss, not a business
			// failure. Recovery may execute again under a new attempt.
			next = journal.RetryPending
		}
	}
	// Retry confirmation while the owner is alive; never rerun the function
	// just to retry a completion write. On shutdown bound the drain so the
	// ownership lock can be released and Node can recover the record.
	var shutdownDeadline time.Time
	for {
		if s.ctx.Err() != nil && shutdownDeadline.IsZero() {
			shutdownDeadline = time.Now().Add(3 * time.Second)
		}
		latest, err := s.journal.Get(task.TaskID)
		if errors.Is(err, journal.ErrTaskNotFound) {
			return
		}
		if err == nil {
			if latest.State != journal.Running || !s.owns(latest, delivery) || latest.ExecutionAttempt != started.ExecutionAttempt {
				slog.Warn("WORKER_COMPLETION_FENCE", "task_id", task.TaskID, "execution", started.ExecutionAttempt)
				return
			}
			_, err = s.journal.CompareAndSwap(latest, next, func(r *journal.Record) {
				if executionErr != nil {
					r.LastError = short(executionErr.Error())
				} else {
					r.LastError = ""
				}
			})
			if err == nil {
				return
			}
		}
		slog.Warn("WORKER_COMPLETION_RETRY", "task_id", task.TaskID, "error", err)
		if !shutdownDeadline.IsZero() && !time.Now().Before(shutdownDeadline) {
			slog.Error("WORKER_COMPLETION_DEFERRED_TO_RECOVERY", "task_id", task.TaskID)
			return
		}
		time.Sleep(s.cfg.PendingRetry())
	}
}

func (s *Service) invoke(task contract.TaskEnvelope) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("worker panic: %v", recovered)
		}
	}()
	return s.execute(s.ctx, task)
}

//go:build linux

package local

import (
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/node"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/shmqueue"
)

func (s *Service) pause() bool {
	timer := time.NewTimer(s.cfg.PendingRetry())
	defer timer.Stop()
	select {
	case <-s.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Service) watchOutput() {
	for s.ctx.Err() == nil {
		sub, err := queue.Subscribe(s.cfg.QueueSocket(), "out:"+s.id)
		if err != nil {
			if !s.pause() {
				return
			}
			continue
		}
		for s.ctx.Err() == nil {
			token, err := shmqueue.NewLeaseToken()
			if err != nil {
				break
			}
			lease, err := s.output.Lease(token, s.cfg.InputLease())
			if errors.Is(err, shmqueue.ErrEmpty) || errors.Is(err, shmqueue.ErrLeased) {
				if err = sub.Wait(s.ctx); err != nil {
					break
				}
				continue
			}
			if err == nil {
				if s.handle(lease.Payload) {
					err = s.output.Ack(token, lease.Sequence)
				} else {
					err = s.output.Nack(token, lease.Sequence)
					if err == nil {
						err = errors.New("target admission not confirmed")
					}
				}
			}
			if err != nil {
				if s.ctx.Err() == nil {
					slog.Warn("OUTPUT_CONSUME_RETRY", "process", s.id, "error", err)
				}
				if !s.pause() {
					break
				}
			}
		}
		_ = sub.Close()
		if !s.pause() {
			return
		}
	}
}

func matches(r journal.Record, d contract.TaskDelivery) bool {
	return r.TargetProcessID == d.TargetProcessID && r.TargetProcessInstanceID == d.TargetProcessInstanceID &&
		r.DeliveryAttempt == d.DeliveryAttempt && journal.EqualTask(r.Task, d.Task)
}

func admissionReq(d contract.TaskDelivery, op, reason string) node.Request {
	return node.Request{Op: op, TaskID: d.Task.TaskID, DeliveryAttempt: d.DeliveryAttempt, Reason: short(reason)}
}

func terminalOrAdmitted(state journal.State) bool {
	switch state {
	case journal.Accepted, journal.Running, journal.Completed, journal.Failed, journal.Expired, journal.LocalAccepted:
		return true
	}
	return false
}

func (s *Service) handle(payload []byte) bool {
	var d contract.TaskDelivery
	if err := json.Unmarshal(payload, &d); err != nil || d.Task.TaskID == "" || d.DeliveryAttempt == 0 {
		slog.Error("INVALID_OUTPUT", "process", s.id, "task_id", d.Task.TaskID, "error", err)
		return true
	}
	if d.TargetProcessID != s.id || d.TargetProcessInstanceID != s.instance {
		// A stable-ID queue can contain messages for an exited instance.
		// flock ensures that only this instance can consume this queue.
		slog.Warn("OLD_OUTPUT_INSTANCE", "task_id", d.Task.TaskID, "target", d.TargetProcessInstanceID)
		return true
	}
	r, err := s.journal.Get(d.Task.TaskID)
	if errors.Is(err, journal.ErrTaskNotFound) {
		slog.Error("OUTPUT_WITHOUT_JOURNAL", "task_id", d.Task.TaskID)
		return true
	}
	if err != nil {
		return false
	}
	if !matches(r, d) || terminalOrAdmitted(r.State) || (r.State == journal.NodePending && r.RejectedAttempt == d.DeliveryAttempt) || r.State == journal.RetryPending {
		return true
	}
	res, err := s.call(admissionReq(d, "admission_check", ""))
	if err != nil {
		// Node may not have re-registered this instance yet; only a
		// journal-confirmed stale or expired delivery may be discarded.
		latest, e := s.journal.Get(d.Task.TaskID)
		return e == nil && (!matches(latest, d) || terminalOrAdmitted(latest.State) ||
			(latest.State == journal.NodePending && latest.RejectedAttempt == d.DeliveryAttempt))
	}
	if res.Duplicate {
		return true
	}
	fn, domain, err := s.lookup(d.Task)
	if err != nil {
		return s.reject(d, err.Error())
	}
	ok, err := s.check(d.Task, fn, domain, d.DeliveryAttempt)
	if err != nil {
		return s.reject(d, err.Error())
	}
	if !ok {
		return s.reject(d, "target resource insufficient")
	}
	gate, err := s.enqueue(d.Task, d.DeliveryAttempt)
	if err != nil {
		return s.reject(d, err.Error())
	}
	// Keep the single reservation across uncertain RPC results. Do not
	// enqueue a second copy after a lost ACCEPT response.
	confirmed := s.confirm(d)
	gate <- confirmed
	return confirmed || s.deliveryResolved(d)
}

func (s *Service) deliveryResolved(d contract.TaskDelivery) bool {
	r, err := s.journal.Get(d.Task.TaskID)
	return err == nil && (!matches(r, d) || terminalOrAdmitted(r.State) || r.State == journal.RetryPending ||
		(r.State == journal.NodePending && r.RejectedAttempt == d.DeliveryAttempt))
}

func (s *Service) reject(d contract.TaskDelivery, reason string) bool {
	_, err := s.call(admissionReq(d, "admission_reject", reason))
	return err == nil || s.deliveryResolved(d)
}

func (s *Service) confirm(d contract.TaskDelivery) bool {
	for s.ctx.Err() == nil {
		r, err := s.journal.Get(d.Task.TaskID)
		if err == nil {
			if !matches(r, d) || (r.State != journal.OutputPending && r.State != journal.OutputQueued && r.State != journal.Accepted) {
				return false
			}
			if r.State == journal.Accepted {
				return true
			}
		}
		if _, err := s.call(admissionReq(d, "admission_accept", "")); err == nil {
			// Confirm against Journal even if the response was duplicated.
			r, err := s.journal.Get(d.Task.TaskID)
			if err == nil && matches(r, d) && r.State == journal.Accepted {
				return true
			}
		}
		if !s.pause() {
			break
		}
	}
	return false
}

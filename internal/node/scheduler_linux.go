//go:build linux

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/processlease"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/shmqueue"
)

// Scheduler owns the sole Input consumer and the sole publisher to each
// Output. The Journal is the durable pending index for process-crash recovery.
type Scheduler struct {
	cfg        nodeconfig.Config
	registry   *Registry
	journal    *journal.Journal
	input      *shmqueue.Queue
	outputs    map[string]*shmqueue.Queue
	wake       chan struct{}
	lastTarget string
}

func OpenScheduler(c nodeconfig.Config, r *Registry) (*Scheduler, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, errors.New("registry required")
	}
	s := &Scheduler{cfg: c, registry: r, outputs: make(map[string]*shmqueue.Queue), wake: make(chan struct{}, 1)}
	var err error
	s.journal, err = journal.Open(c.JournalName())
	if err != nil {
		return nil, err
	}
	s.input, err = shmqueue.OpenQueue(c.InputName())
	if err != nil {
		s.Close()
		return nil, err
	}
	for _, id := range c.Processes {
		q, err := shmqueue.OpenQueue(c.OutputName(id))
		if err != nil {
			s.Close()
			return nil, err
		}
		s.outputs[id] = q
	}
	return s, nil
}

// Close must be called after Run returns.
func (s *Scheduler) Close() {
	for _, q := range s.outputs {
		_ = q.Close()
	}
	if s.input != nil {
		_ = s.input.Close()
	}
	if s.journal != nil {
		_ = s.journal.Close()
	}
}

func (s *Scheduler) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Run separates Input consumption from output routing. Pending tasks are
// revisited on load events, admission rejection and a bounded timer, not a
// spin loop; the timer also covers missed wakeups and expiration.
func (s *Scheduler) Run(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.watchInput(ctx)
	}()
	defer func() { <-done }()
	ticker := time.NewTicker(s.cfg.PendingRetry())
	defer ticker.Stop()
	s.Wake()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return
		}
		s.schedule(ctx)
	}
}

func (s *Scheduler) watchInput(ctx context.Context) {
	for ctx.Err() == nil {
		sub, err := queue.Subscribe(s.cfg.QueueSocket(), "input")
		if err != nil {
			if !pause(ctx, s.cfg.PendingRetry()) {
				return
			}
			continue
		}
		// Subscribe first, then scan; reconnect always scans existing SHM.
		for ctx.Err() == nil {
			token, err := shmqueue.NewLeaseToken()
			if err != nil {
				slog.Error("INPUT_TOKEN_FAILED", "error", err)
				break
			}
			lease, err := s.input.Lease(token, s.cfg.InputLease())
			if errors.Is(err, shmqueue.ErrEmpty) || errors.Is(err, shmqueue.ErrLeased) {
				err = sub.Wait(ctx)
				if err != nil {
					break
				}
				continue
			}
			if err == nil {
				err = s.consume(lease, token)
			}
			if err != nil {
				slog.Warn("INPUT_RETRY", "error", err)
				if !pause(ctx, s.cfg.PendingRetry()) {
					break
				}
			}
		}
		_ = sub.Close()
		if !pause(ctx, s.cfg.PendingRetry()) {
			return
		}
	}
}

func validTask(t contract.TaskEnvelope) bool {
	return t.Version == contract.TaskEnvelopeVersion && strings.TrimSpace(t.TaskID) != "" &&
		len(t.TaskID) <= 128 && t.SourceProcessInstanceID != "" && len(t.SourceProcessInstanceID) <= 128 &&
		t.AppName != "" && t.FuncName != "" && t.SOName != "" && t.SessionID != "" && t.DataRef != "" &&
		!math.IsNaN(t.Resource.CPUCores) && !math.IsInf(t.Resource.CPUCores, 0) &&
		t.Resource.CPUCores > 0 && t.Resource.MemoryMB > 0 && t.Resource.MemoryMB <= math.MaxUint64/(1<<20)
}

func (s *Scheduler) consume(lease shmqueue.MessageLease, token shmqueue.LeaseToken) error {
	var task contract.TaskEnvelope
	if err := json.Unmarshal(lease.Payload, &task); err != nil || len(lease.Payload) > 2048 || !validTask(task) {
		// A malformed message cannot be routed. Emit an explicit diagnostic
		// instead of blocking all following tasks behind a poison record.
		slog.Error("INVALID_INPUT", "task_id", task.TaskID, "sequence", lease.Sequence, "error", err)
		// If a matching registered task exists, record its failure first.
		if task.TaskID != "" {
			r, getErr := s.journal.Get(task.TaskID)
			if getErr == nil && journal.EqualTask(r.Task, task) && (r.State == journal.Created || r.State == journal.InputQueued) {
				if _, err := s.journal.CompareAndSwap(r, journal.Failed, func(r *journal.Record) { r.LastError = "invalid input envelope" }); err != nil {
					return err
				}
			} else if getErr != nil && !errors.Is(getErr, journal.ErrTaskNotFound) {
				return getErr
			}
		}
		return s.input.Ack(token, lease.Sequence)
	}
	rec, err := s.journal.Get(task.TaskID)
	if errors.Is(err, journal.ErrTaskNotFound) {
		// F3 requires registration before any Input publication. A missing
		// record is either stale after GC or an invalid producer; never
		// recreate it from a queued duplicate.
		slog.Warn("INPUT_WITHOUT_JOURNAL", "task_id", task.TaskID, "sequence", lease.Sequence)
		return s.input.Ack(token, lease.Sequence)
	}
	if err != nil {
		_ = s.input.Nack(token, lease.Sequence)
		return err
	}
	if !journal.EqualTask(rec.Task, task) {
		slog.Error("INPUT_TASK_ID_CONFLICT", "task_id", task.TaskID, "sequence", lease.Sequence)
		return s.input.Ack(token, lease.Sequence)
	}
	if rec.State == journal.Created || rec.State == journal.InputQueued {
		_, err = s.journal.CompareAndSwap(rec, journal.NodePending, func(r *journal.Record) {
			r.NodeClaimedAt = time.Now()
		})
		if err != nil {
			_ = s.input.Nack(token, lease.Sequence)
			return err
		}
	}
	// Duplicate Input cannot reset an already advanced Journal record.
	if err := s.input.Ack(token, lease.Sequence); err != nil {
		return err
	}
	slog.Info("TASK_INPUT_ACK", "task_id", task.TaskID, "sequence", lease.Sequence)
	s.Wake()
	return nil
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (s *Scheduler) deadline(r journal.Record) time.Time {
	start := r.NodeClaimedAt
	if start.IsZero() {
		start = r.CreatedAt
	}
	d := start.Add(s.cfg.MaxWait())
	if !r.Task.Deadline.IsZero() && r.Task.Deadline.Before(d) {
		d = r.Task.Deadline
	}
	return d
}

func (s *Scheduler) expire(r journal.Record) {
	_, err := s.journal.CompareAndSwap(r, journal.Expired, func(r *journal.Record) {
		if r.LastError == "" {
			r.LastError = "node scheduling deadline exceeded"
		} else {
			r.LastError = "node scheduling deadline exceeded: " + r.LastError
		}
	})
	if err == nil {
		slog.Warn("TASK_EXPIRED", "task_id", r.Task.TaskID, "attempt", r.DeliveryAttempt)
	} else if !errors.Is(err, journal.ErrStateConflict) {
		slog.Error("TASK_EXPIRE_FAILED", "task_id", r.Task.TaskID, "error", err)
	}
}

func (s *Scheduler) schedule(ctx context.Context) {
	now := time.Now()
	s.monitor(now)
	owners := make(map[string]bool)
	lost := func(instance string) bool {
		if v, ok := owners[instance]; ok {
			return v
		}
		v := s.ownerLost(instance)
		owners[instance] = v
		return v
	}
	records, err := s.journal.List()
	if err != nil {
		slog.Error("PENDING_SCAN_FAILED", "error", err)
		return
	}
	for _, r := range records {
		if ctx.Err() != nil {
			return
		}
		switch r.State {
		case journal.Created:
			if lost(r.Task.SourceProcessInstanceID) {
				s.recoverTask(r, "source process exited before submission")
			}
			continue
		case journal.InputQueued:
			// A durable InputQueued record is sufficient for takeover even
			// if its notification or queue ACK was lost.
			_, _ = s.journal.CompareAndSwap(r, journal.NodePending, func(r *journal.Record) {
				r.NodeClaimedAt = now
			})
			continue
		case journal.LocalAccepted, journal.Accepted, journal.Running:
			// Scheduling deadline is not an execution timeout. Only
			// confirmed owner loss can revoke an admitted/running task.
			if lost(r.TargetProcessInstanceID) {
				s.recoverTask(r, "execution owner exited")
			}
			continue
		case journal.OutputPending, journal.OutputQueued:
			if lost(r.TargetProcessInstanceID) {
				s.recoverTask(r, "delivery owner exited")
				continue
			}
		case journal.NodePending, journal.RetryPending:
		default:
			continue
		}
		if !time.Now().Before(s.deadline(r)) {
			s.expire(r)
			continue
		}
		switch r.State {
		case journal.NodePending, journal.RetryPending:
			s.route(ctx, r)
		case journal.OutputPending:
			if _, live := s.registry.Live(r.TargetProcessID, r.TargetProcessInstanceID, time.Now()); live {
				s.publish(ctx, r)
			}
		}
	}
	if n, err := s.journal.Reclaim(now.Add(-s.cfg.JournalRetention())); err != nil {
		slog.Error("JOURNAL_RECLAIM_FAILED", "error", err)
	} else if n > 0 {
		slog.Info("JOURNAL_RECLAIMED", "count", n)
	}
}

// A managed instance is DEAD only when the kernel has released its own
// lifetime lock. An unavailable proof is not evidence of death.
func (s *Scheduler) ownerLost(instance string) bool {
	if instance == "" {
		return false
	}
	if processlease.Managed(instance) {
		known, held, err := processlease.State(s.cfg, instance)
		return err == nil && known && !held
	}
	// Legacy test clients have no ownership proof. Only a known, expired
	// registration or replacement permits recovery; do not guess after restart.
	for _, p := range s.registry.Processes() {
		if p.Instance == instance {
			return p.State == ProcessDead
		}
	}
	return false
}

func (s *Scheduler) monitor(now time.Time) {
	for _, p := range s.registry.Processes() {
		if p.State == ProcessDead {
			continue
		}
		state := ProcessReady
		if processlease.Managed(p.Instance) {
			known, held, err := processlease.State(s.cfg, p.Instance)
			if err == nil && known && !held {
				state = ProcessDead
			} else if err != nil || !known || !fresh(now, p.HeartbeatAt, s.registry.heartbeatTTL) {
				state = ProcessSuspect
			}
		} else if !fresh(now, p.HeartbeatAt, s.registry.heartbeatTTL) {
			state = ProcessDead
		}
		if state != p.State {
			s.registry.UpdateHealth(p.ID, p.Instance, p.HeartbeatAt, state)
			slog.Info("PROCESS_HEALTH", "process", p.ID, "instance", p.Instance, "state", state)
		}
	}
}

func (s *Scheduler) recoverTask(r journal.Record, reason string) {
	_, err := s.journal.CompareAndSwap(r, journal.RetryPending, func(r *journal.Record) {
		r.LastError = reason
		if r.NodeClaimedAt.IsZero() {
			r.NodeClaimedAt = time.Now()
		}
	})
	if err == nil {
		slog.Warn("TASK_RECOVERED", "task_id", r.Task.TaskID, "state", r.State, "delivery", r.DeliveryAttempt, "execution", r.ExecutionAttempt)
		s.Wake()
	} else if !errors.Is(err, journal.ErrStateConflict) {
		slog.Error("TASK_RECOVERY_FAILED", "task_id", r.Task.TaskID, "error", err)
	}
}

func score(p Process, req contract.ResourceSpec) float64 {
	return p.Load.CPUAvailable/req.CPUCores + float64(p.Load.MemoryAvailable)/float64(req.MemoryMB*(1<<20))
}

func (s *Scheduler) candidates(r journal.Record, now time.Time) []Process {
	all := s.registry.Candidates(r.Task.Resource, now)
	out := all[:0]
	for _, p := range all {
		sampleAt := p.LoadAt
		if !p.Load.SampleTime.IsZero() {
			sampleAt = p.Load.SampleTime
		}
		if p.Instance == r.Task.SourceProcessInstanceID && !sampleAt.After(r.NodeClaimedAt) {
			continue
		}
		if sampleAt.UnixNano() <= r.RejectedLoads[p.ID] {
			continue
		}
		out = append(out, p)
	}
	sort.SliceStable(out, func(i, k int) bool {
		a, b := out[i], out[k]
		if idle(a.Load) != idle(b.Load) {
			return idle(a.Load) > idle(b.Load)
		}
		if x, y := score(a, r.Task.Resource), score(b, r.Task.Resource); x != y {
			return x > y
		}
		// Stable ID order, rotating past the most recent target on ties.
		aa, bb := a.ID > s.lastTarget, b.ID > s.lastTarget
		if aa != bb {
			return aa
		}
		return a.ID < b.ID
	})
	return out
}

func (s *Scheduler) route(ctx context.Context, rec journal.Record) {
	for _, p := range s.candidates(rec, time.Now()) {
		if ctx.Err() != nil {
			return
		}
		if !time.Now().Before(s.deadline(rec)) {
			s.expire(rec)
			return
		}
		// Revalidate freshness just before assigning a target. This remains
		// advisory; the target performs actual resource admission.
		if current, live := s.registry.Live(p.ID, p.Instance, time.Now()); !live || !fresh(time.Now(), current.LoadAt, s.registry.loadTTL) || current.Load.InvalidReason != "" || (!current.Load.SampleTime.IsZero() && !fresh(time.Now(), current.Load.SampleTime, s.registry.loadTTL)) || current.LoadSequence != p.LoadSequence {
			continue
		}
		if rec.DeliveryAttempt == math.MaxUint32 {
			_, _ = s.journal.CompareAndSwap(rec, journal.Failed, func(r *journal.Record) { r.LastError = "delivery attempt counter exhausted" })
			return
		}
		next, err := s.journal.CompareAndSwap(rec, journal.OutputPending, func(r *journal.Record) {
			r.TargetProcessID = p.ID
			r.TargetProcessInstanceID = p.Instance
			r.DeliveryAttempt++
			r.AttemptWrites = 0
			r.TargetCheck = nil
		})
		if err != nil {
			return
		}
		s.lastTarget = p.ID
		s.publish(ctx, next)
		rec, err = s.journal.Get(rec.Task.TaskID)
		if err != nil || rec.State != journal.NodePending {
			return
		}
		// A failed output write can immediately try the next candidate.
	}
}

func (s *Scheduler) publish(ctx context.Context, rec journal.Record) {
	q := s.outputs[rec.TargetProcessID]
	if q == nil {
		s.returnPending(rec, "unknown target output")
		return
	}
	delivery := contract.TaskDelivery{Task: rec.Task, TargetProcessID: rec.TargetProcessID,
		TargetProcessInstanceID: rec.TargetProcessInstanceID, DeliveryAttempt: rec.DeliveryAttempt}
	payload, err := json.Marshal(delivery)
	_, maxBytes := q.Layout()
	if err != nil || len(payload) > int(maxBytes) {
		_, e := s.journal.CompareAndSwap(rec, journal.Failed, func(r *journal.Record) {
			r.LastError = "queue=out:" + rec.TargetProcessID + ": output envelope exceeds configured capacity or encoding failed"
		})
		if e != nil {
			slog.Error("OUTPUT_FAILURE_RECORD_FAILED", "task_id", rec.Task.TaskID, "error", e)
		}
		return
	}
	for rec.AttemptWrites < s.cfg.WriteLimit() {
		if ctx.Err() != nil {
			return
		}
		remaining := time.Until(s.deadline(rec))
		if remaining <= 0 {
			s.expire(rec)
			return
		}
		// Count before writing, including uncertain writes across restart.
		next, err := s.journal.CompareAndSwap(rec, journal.OutputPending, func(r *journal.Record) {
			r.AttemptWrites++
			r.QueueWriteAttempts++
		})
		if err != nil {
			return
		}
		rec = next
		err = q.Write(payload, min(remaining, s.cfg.OutputWriteTimeout()))
		if err == nil {
			slog.Info("TASK_OUTPUT_WRITTEN", "task_id", rec.Task.TaskID, "target", rec.TargetProcessID, "attempt", rec.DeliveryAttempt, "envelope_bytes", len(payload))
			updateErr := s.finishOutput(rec)
			// Target may already have admitted or rejected the same attempt.
			if updateErr != nil && !errors.Is(updateErr, journal.ErrStateConflict) {
				slog.Error("OUTPUT_COMMIT_RECORD_FAILED", "task_id", rec.Task.TaskID, "error", updateErr)
			}
			if _, notifyErr := queue.Notify(s.cfg.QueueSocket(), "out:"+rec.TargetProcessID); notifyErr != nil {
				// Committed SHM remains authoritative. Queue Process rescans.
				slog.Warn("OUTPUT_NOTIFY_FAILED", "task_id", rec.Task.TaskID, "error", notifyErr)
			}
			return
		}
		slog.Warn("OUTPUT_WRITE_FAILED", "task_id", rec.Task.TaskID, "attempt", rec.DeliveryAttempt, "write", rec.AttemptWrites, "error", err)
	}
	s.returnPending(rec, "queue=out:"+rec.TargetProcessID+": output write retry limit reached")
}

func (s *Scheduler) returnPending(rec journal.Record, reason string) {
	if _, err := s.journal.CompareAndSwap(rec, journal.NodePending, func(r *journal.Record) { r.LastError = reason }); err != nil && !errors.Is(err, journal.ErrStateConflict) {
		slog.Error("OUTPUT_REQUEUE_FAILED", "task_id", rec.Task.TaskID, "error", err)
	}
}

// Admission is the fenced target-side control protocol. A target must check
// before enqueueing, and must not release its worker execution gate until
// admission_accept succeeds. Queue ACK is the target Watcher's responsibility.
func (s *Scheduler) Admission(req Request, now time.Time) Response {
	fail := func(code string, err error) Response { return Response{Code: code, Error: err.Error()} }
	if req.Version != 1 || req.TaskID == "" || req.DeliveryAttempt == 0 {
		return fail("INVALID", errors.New("invalid admission request"))
	}
	p, live := s.registry.Live(req.ID, req.Instance, now)
	if !live {
		return fail("STALE_INSTANCE", ErrStaleInstance)
	}
	if len(req.Reason) > 256 {
		return fail("INVALID", errors.New("rejection reason too long"))
	}
	// Publication may advance OUTPUT_PENDING -> OUTPUT_QUEUED between
	// reading and committing an admission result. Re-read on CAS conflict,
	// but always revalidate the full delivery fence before retrying.
	for attempt := 0; attempt < 4; attempt++ {
		r, err := s.journal.Get(req.TaskID)
		if errors.Is(err, journal.ErrTaskNotFound) {
			return fail("STALE_DELIVERY", err)
		}
		if err != nil {
			return fail("RETRY", err)
		}
		if r.TargetProcessID != req.ID || r.TargetProcessInstanceID != req.Instance || r.DeliveryAttempt != req.DeliveryAttempt {
			return fail("STALE_DELIVERY", errors.New("stale delivery attempt"))
		}
		if (req.Op == "admission_check" || req.Op == "admission_accept") &&
			(r.State == journal.Accepted || r.State == journal.Running || r.State == journal.Completed) {
			return Response{Duplicate: true}
		}
		if req.Op == "admission_reject" && r.State == journal.NodePending && r.RejectedAttempt == req.DeliveryAttempt {
			return Response{Duplicate: true}
		}
		if r.State != journal.OutputPending && r.State != journal.OutputQueued {
			return fail("STALE_DELIVERY", fmt.Errorf("delivery not admissible in state %s", r.State))
		}
		if !maxTime(now, time.Now()).Before(s.deadline(r)) {
			s.expire(r)
			return fail("EXPIRED", errors.New("delivery deadline exceeded"))
		}
		switch req.Op {
		case "admission_check":
			return Response{}
		case "admission_accept":
			_, err = s.journal.CompareAndSwap(r, journal.Accepted, nil)
		case "admission_reject":
			_, err = s.journal.CompareAndSwap(r, journal.NodePending, func(r *journal.Record) {
				if r.RejectedLoads == nil {
					r.RejectedLoads = make(map[string]int64)
				}
				r.RejectedLoads[req.ID] = max(p.LoadAt.UnixNano(), now.UnixNano())
				r.RejectedAttempt = req.DeliveryAttempt
				r.LastError = "target rejected: " + req.Reason
			})
			if err == nil {
				s.Wake()
			}
		default:
			return fail("INVALID", errors.New("unknown admission operation"))
		}
		if errors.Is(err, journal.ErrStateConflict) {
			continue
		}
		if err != nil {
			return fail("RETRY", err)
		}
		return Response{}
	}
	return fail("RETRY", journal.ErrStateConflict)
}

// RecordCheck stores task-specific diagnostics only. It never modifies global
// core load and never decides target admission.
func (s *Scheduler) RecordCheck(req Request, now time.Time) Response {
	if req.Version != 1 || req.Check == nil {
		return Response{Error: "missing task resource check", Code: "INVALID"}
	}
	if _, live := s.registry.Live(req.ID, req.Instance, now); !live {
		return Response{Error: ErrStaleInstance.Error(), Code: "STALE_INSTANCE"}
	}
	if err := s.journal.RecordCheck(req.TaskID, req.ID, req.Instance, req.DeliveryAttempt, *req.Check); err != nil {
		return Response{Error: err.Error(), Code: "RETRY"}
	}
	return Response{}
}

// finishOutput reconciles concurrent target resource telemetry. A version
// change in the same attempt must not force a needless second publication.
func (s *Scheduler) finishOutput(rec journal.Record) error {
	for range 4 {
		_, err := s.journal.CompareAndSwap(rec, journal.OutputQueued, nil)
		if !errors.Is(err, journal.ErrStateConflict) {
			return err
		}
		latest, err := s.journal.Get(rec.Task.TaskID)
		if err != nil {
			return err
		}
		if latest.State != journal.OutputPending || latest.DeliveryAttempt != rec.DeliveryAttempt ||
			latest.TargetProcessID != rec.TargetProcessID || latest.TargetProcessInstanceID != rec.TargetProcessInstanceID {
			return nil
		}
		rec = latest
	}
	return journal.ErrStateConflict
}

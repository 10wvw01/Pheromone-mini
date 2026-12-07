//go:build linux

package taskjournal

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

type Pool interface {
	TryEnqueue(Task) error
}

type PoolFunc func(Task) error

func (f PoolFunc) TryEnqueue(task Task) error { return f(task) }

type AdmissionResult struct {
	TaskID           string
	TargetProcessID  string
	Accepted         bool
	Duplicate        bool
	ExecutionAttempt uint32
}

func EncodeTask(task Task) ([]byte, error) { return json.Marshal(task) }

func DecodeTask(payload []byte) (Task, error) {
	var task Task
	err := json.Unmarshal(payload, &task)
	if err == nil && task.TaskID == "" {
		err = errors.New("TaskID missing from queue payload")
	}
	return task, err
}

// DispatchLocal registers the Task before invoking the local third-party Pool.
// If the Task already reached a later state, it is treated as a duplicate delivery.
func DispatchLocal(j *Journal, task Task, processInstanceID string, pool Pool) (Record, error) {
	rec, _, err := j.Create(task)
	if err != nil {
		return Record{}, err
	}
	if rec.State != Created && rec.State != RetryPending {
		return rec, nil
	}
	if err := pool.TryEnqueue(task); err != nil {
		return rec, err
	}
	return j.Transition(task.TaskID, rec.State, LocalAccepted, func(r *Record) {
		r.TargetProcessInstanceID = processInstanceID
	})
}

// SubmitInput registers the Task before writing Task Input. A crash after queue
// commit but before INPUT_QUEUED leaves CREATED in the journal; Node can dedupe it.
func SubmitInput(j *Journal, input *shmqueue.Queue, task Task, timeout time.Duration) (Record, error) {
	rec, _, err := j.Create(task)
	if err != nil {
		return Record{}, err
	}
	if rec.State != Created && rec.State != RetryPending {
		return rec, nil
	}
	payload, err := EncodeTask(task)
	if err != nil {
		return rec, err
	}
	if err := input.Write(payload, timeout); err != nil {
		return rec, err
	}
	return finishPublication(j, task.TaskID, rec.State, InputQueued, 0, "")
}

// finishPublication reconciles the case where an independent watcher has already
// advanced the journal after the SHM write became visible. A committed queue
// write is not a failed submission merely because its consumer got there first.
// This is scoped to the PoC's single publisher per task/delivery.
func finishPublication(j *Journal, taskID string, from, to State, attempt uint32, target string) (Record, error) {
 rec, err := j.Transition(taskID, from, to, nil)
 if !errors.Is(err, ErrStateConflict) { return rec, err }
 latest, getErr := j.Get(taskID)
 if getErr != nil { return Record{}, getErr }
 if to == InputQueued {
  switch latest.State {
  case InputQueued, NodePending, OutputPending, OutputQueued, Accepted, Running, Completed, Failed, Expired, RetryPending:
   return latest, nil
  }
 } else if to == OutputQueued && latest.DeliveryAttempt == attempt && latest.TargetProcessInstanceID == target {
  switch latest.State {
  case OutputQueued, Accepted, Running, Completed, Failed, NodePending, RetryPending, Expired:
   return latest, nil
  }
 }
 return latest, err
}

// HandleInputLease performs Journal handoff before queue ACK. If the Node
// Scheduler dies before ACK, the queue lease expires and the same TaskID is
// delivered again; Journal.Create/Transition are idempotently reconciled.
func HandleInputLease(j *Journal, input *shmqueue.Queue, lease shmqueue.MessageLease, token shmqueue.LeaseToken) (Record, error) {
	task, err := DecodeTask(lease.Payload)
	if err != nil {
		return Record{}, err
	}
	rec, _, err := j.Create(task)
	if err != nil {
		return Record{}, err
	}
	switch rec.State {
	case Created, InputQueued, RetryPending:
		rec, err = j.Transition(task.TaskID, rec.State, NodePending, nil)
		if err != nil {
			return Record{}, err
		}
	}
	if err := input.Ack(token, lease.Sequence); err != nil {
		return rec, err
	}
	return rec, nil
}

// DispatchOutput records target selection before queue publication. If publication
// succeeds but the state update is interrupted, the queue message is still safe to
// process because the journal already contains the Task and target.
func DispatchOutput(j *Journal, output *shmqueue.Queue, taskID, targetProcessID string, timeout time.Duration) (Record, error) {
	rec, err := j.Get(taskID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != NodePending && rec.State != RetryPending {
		return rec, fmt.Errorf("cannot dispatch output from state %s", rec.State)
	}
	rec, err = j.Transition(taskID, rec.State, OutputPending, func(r *Record) {
		r.TargetProcessInstanceID = targetProcessID
		r.DeliveryAttempt++
	})
	if err != nil {
		return Record{}, err
	}
	payload, err := EncodeTask(rec.Task)
	if err != nil {
		return rec, err
	}
	if err := output.Write(payload, timeout); err != nil {
		updated, transitionErr := j.Transition(taskID, OutputPending, NodePending, func(r *Record) { r.LastError = err.Error() })
		if transitionErr != nil {
			return rec, fmt.Errorf("output write failed: %v; journal rollback failed: %w", err, transitionErr)
		}
		return updated, err
	}
	return finishPublication(j, taskID, OutputPending, OutputQueued, rec.DeliveryAttempt, rec.TargetProcessInstanceID)
}

// ResumeOutput retries an OUTPUT_PENDING task after Node Scheduler restart. If
// the previous process wrote the queue message but crashed before recording
// OUTPUT_QUEUED, this may create a duplicate delivery; TaskID dedupe handles it.
func ResumeOutput(j *Journal, output *shmqueue.Queue, taskID string, timeout time.Duration) (Record, error) {
	rec, err := j.Get(taskID)
	if err != nil {
		return Record{}, err
	}
	if rec.State != OutputPending {
		return rec, fmt.Errorf("cannot resume output from state %s", rec.State)
	}
	payload, err := EncodeTask(rec.Task)
	if err != nil {
		return rec, err
	}
	if err := output.Write(payload, timeout); err != nil {
		return rec, err
	}
	return finishPublication(j, taskID, OutputPending, OutputQueued, rec.DeliveryAttempt, rec.TargetProcessInstanceID)
}

// HandleOutputLease persists ACCEPTED (the Admission ACK) before ACKing the
// queue delivery. A redelivery after this point sees ACCEPTED and skips TryEnqueue.
func HandleOutputLease(j *Journal, output *shmqueue.Queue, lease shmqueue.MessageLease, token shmqueue.LeaseToken, targetProcessID string, pool Pool) (AdmissionResult, error) {
	task, err := DecodeTask(lease.Payload)
	if err != nil {
		return AdmissionResult{}, err
	}
	rec, err := j.Get(task.TaskID)
	if err != nil {
		return AdmissionResult{}, err
	}
	result := AdmissionResult{TaskID: task.TaskID, TargetProcessID: targetProcessID}
	switch rec.State {
	case Accepted, Running, Completed, Failed, Expired, LocalAccepted, NodePending, RetryPending:
		result.Duplicate = true
		result.Accepted = rec.State == Accepted || rec.State == Running || rec.State == Completed || rec.State == LocalAccepted
		result.ExecutionAttempt = rec.ExecutionAttempt
		if err := output.Ack(token, lease.Sequence); err != nil {
			return result, err
		}
		return result, nil
	case OutputPending, OutputQueued:
	default:
		return result, fmt.Errorf("unexpected journal state for output delivery: %s", rec.State)
	}
	if err := pool.TryEnqueue(task); err != nil {
		_, transitionErr := j.Transition(task.TaskID, rec.State, NodePending, func(r *Record) { r.LastError = err.Error() })
		if transitionErr != nil {
			return result, fmt.Errorf("pool rejected: %v; journal update failed: %w", err, transitionErr)
		}
		if ackErr := output.Ack(token, lease.Sequence); ackErr != nil {
			return result, ackErr
		}
		return result, err
	}
	accepted, err := j.Transition(task.TaskID, rec.State, Accepted, func(r *Record) {
		r.TargetProcessInstanceID = targetProcessID
	})
	if err != nil {
		return result, err
	}
	result.Accepted = true
	result.ExecutionAttempt = accepted.ExecutionAttempt
	if err := output.Ack(token, lease.Sequence); err != nil {
		return result, err
	}
	return result, nil
}

func WorkerStarted(j *Journal, taskID, processInstanceID string) (Record, error) {
	rec, err := j.Get(taskID)
	if err != nil {
		return Record{}, err
	}
	if rec.State == Running {
		return rec, nil
	}
	if rec.State != LocalAccepted && rec.State != Accepted {
		return Record{}, fmt.Errorf("cannot start worker from state %s", rec.State)
	}
	return j.Transition(taskID, rec.State, Running, func(r *Record) {
		r.TargetProcessInstanceID = processInstanceID
		r.ExecutionAttempt++
	})
}

func WorkerCompleted(j *Journal, taskID string) (Record, error) {
	rec, err := j.Get(taskID)
	if err != nil {
		return Record{}, err
	}
	if rec.State == Completed {
		return rec, nil
	}
	return j.Transition(taskID, Running, Completed, nil)
}

func WorkerFailed(j *Journal, taskID string, cause error) (Record, error) {
	rec, err := j.Get(taskID)
	if err != nil {
		return Record{}, err
	}
	if rec.State == Failed {
		return rec, nil
	}
	message := "business execution failed"
	if cause != nil {
		message = cause.Error()
	}
	return j.Transition(taskID, Running, Failed, func(r *Record) { r.LastError = message })
}

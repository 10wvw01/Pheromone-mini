package engine

import (
	"fmt"
)

// nextTaskID returns a process-epoch scoped monotonically increasing TaskID.
// It is available before Node registration, as required by the Queue contract.
func (r *Runtime) nextTaskID() (string, error) {
	if r.taskIDErr != nil {
		return "", fmt.Errorf("create local process epoch: %w", r.taskIDErr)
	}
	sequence := r.taskSequence.Add(1)
	if sequence == 0 {
		return "", fmt.Errorf("local TaskID sequence exhausted")
	}
	return fmt.Sprintf("%s:%d", r.localEpochID, sequence), nil
}

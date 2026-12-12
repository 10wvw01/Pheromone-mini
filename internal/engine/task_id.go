package engine

import (
	"fmt"
)

// nextTaskID returns a process-epoch scoped monotonically increasing TaskID.
// It is available before Node registration, as required by the Queue contract.
// nextTaskID 生成运行时下一条任务标识。
// 返回：新分配的任务标识及序号生成错误。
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

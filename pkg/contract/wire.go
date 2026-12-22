package contract

import (
	"bytes"
	"encoding/json"
	"triggerEngine/pkg/taskapi"
)

// Keep the public Task ABI flat and put the event context on the wire once.
type wireTask struct {
	TaskID  string `json:"task_id"`
	AppName string `json:"app_name"`
	FunctionDefinition
	Artifact Artifact `json:"artifact"`
	Event    struct {
		EventID   string `json:"event_id"`
		SessionID string `json:"session_id"`
		Bucket    string `json:"bucket"`
		Key       string `json:"key"`
		DataRef   string `json:"data_ref"`
	} `json:"event_context"`
	Target   RuntimeIdentity `json:"target"`
	Deadline int64           `json:"deadline"`
	Trace
}

func (t TaskInstance) MarshalJSON() ([]byte, error) {
	w := wireTask{TaskID: t.TaskID, AppName: t.AppName, FunctionDefinition: t.Definition, Artifact: t.Artifact, Target: t.Target, Deadline: t.Deadline, Trace: t.Trace}
	w.Event.EventID = t.EventID
	w.Event.SessionID = t.SessionID
	w.Event.Bucket = t.Bucket
	w.Event.Key = t.Key
	w.Event.DataRef = t.DataRef
	return json.Marshal(w)
}
func (t *TaskInstance) UnmarshalJSON(b []byte) error {
	var w wireTask
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&w); err != nil {
		return err
	}
	e := w.Event
	*t = TaskInstance{TaskContext: taskapi.TaskContext{TaskID: w.TaskID, AppName: w.AppName, FuncName: w.Func, EventID: e.EventID, SessionID: e.SessionID, Bucket: e.Bucket, Key: e.Key, DataRef: e.DataRef}, Definition: w.FunctionDefinition, Artifact: w.Artifact, Target: w.Target, Deadline: w.Deadline, Trace: w.Trace}
	return nil
}

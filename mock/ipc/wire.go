package ipc

import (
	"encoding/json"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type IPCEnvelope struct {
	Version   string          `json:"version"`
	RequestID string          `json:"request_id,omitempty"`
	Type      string          `json:"type"`
	AppName   string          `json:"app_name,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Error     *IPCError       `json:"error,omitempty"`
}
type IPCError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}
type PutObjectRequest struct {
	RequestID  string       `json:"request_id"`
	AppName    string       `json:"app_name"`
	ObjectType string       `json:"object_type"`
	SourcePID  *taskapi.PID `json:"source_pid"`
	Data       []byte       `json:"data"`
}
type PutObjectResponse struct {
	RequestID string         `json:"request_id"`
	ObjRef    taskapi.ObjRef `json:"obj_ref"`
	Committed bool           `json:"committed"`
	Notified  bool           `json:"notified"`
}
type GetObjectRequest struct {
	RequestID string         `json:"request_id"`
	AppName   string         `json:"app_name"`
	ObjRef    taskapi.ObjRef `json:"obj_ref"`
}
type GetObjectResponse struct {
	RequestID  string `json:"request_id"`
	ObjectType string `json:"object_type"`
	Data       []byte `json:"data"`
}
type EventDTO struct {
	AppName   string           `json:"app_name"`
	Category  string           `json:"category"`
	Type      string           `json:"type"`
	Objs      []taskapi.ObjRef `json:"objs"`
	Pid       *taskapi.PID     `json:"pid"`
	PoolEpoch string           `json:"pool_epoch"`
}
type TaskEnvelope struct {
	TaskID      string            `json:"task_id"`
	AppName     string            `json:"app_name"`
	Task        taskapi.Task      `json:"task"`
	Target      c.RuntimeIdentity `json:"target"`
	DeadlineNS  int64             `json:"deadline_ns"`
	ArtifactSHA string            `json:"artifact_sha256"`
	Resource    c.Demand          `json:"resource"`
	Revision    uint64            `json:"revision"`
}
type MessageWire struct {
	MessageID string           `json:"message_id"`
	AppName   string           `json:"app_name"`
	MsgGob    []byte           `json:"msg_gob"`
	Objs      []taskapi.ObjRef `json:"objs"`
	Pid       *taskapi.PID     `json:"pid"`
}
type EventAckDTO struct {
	ObjRef taskapi.ObjRef `json:"obj_ref"`
}
type Hello struct {
	SHA   string `json:"config_sha256"`
	Epoch string `json:"epoch"`
	App   string `json:"app_name"`
	Ready bool   `json:"ready"`
}
type Owner struct {
	Kind  string         `json:"owner_type"`
	ID    string         `json:"owner_id"`
	Ref   taskapi.ObjRef `json:"obj_ref"`
	Until int64          `json:"lease_until_ns"`
}
type Registration struct {
	ID       string     `json:"runtime_id"`
	Endpoint string     `json:"endpoint"`
	Platform c.Platform `json:"platform"`
	Workers  int        `json:"workers"`
	Capacity int        `json:"queue_size"`
	Instance string     `json:"instance"`
}
type Registered struct {
	c.RuntimeIdentity
	Interval int64 `json:"report_interval_ns"`
}
type Retire struct {
	c.RuntimeIdentity
	Exit bool `json:"unregister"`
}
type Resolve struct {
	ID     string            `json:"task_id"`
	Target c.RuntimeIdentity `json:"target"`
}
type MessageAck struct {
	ID     string `json:"message_id"`
	OK     bool   `json:"success"`
	Reason string `json:"reason"`
}

func Task(t c.TaskInstance) TaskEnvelope {
	return TaskEnvelope{t.TaskID, t.AppName, taskapi.Task{SoName: t.Definition.SO, FuncName: t.FuncName, Objs: []*taskapi.ObjRef{&t.Ref}, Pid: &t.PID}, t.Target, t.Deadline, t.Artifact.SHA, t.Definition.Resource, 1}
}
func (t TaskEnvelope) Instance() c.TaskInstance {
	return c.TaskInstance{TaskID: t.TaskID, AppName: t.AppName, FuncName: t.Task.FuncName, Ref: *t.Task.Objs[0], PID: *t.Task.Pid, Target: t.Target, Deadline: t.DeadlineNS, Definition: c.FunctionDefinition{SO: t.Task.SoName, Func: t.Task.FuncName, Resource: t.Resource}, Artifact: c.Artifact{Platform: c.Local(), SHA: t.ArtifactSHA}}
}

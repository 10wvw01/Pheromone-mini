package taskapi

import "context"

type TaskContext struct {
	TaskID    string `json:"task_id"`
	AppName   string `json:"app_name"`
	FuncName  string `json:"func_name"`
	EventID   string `json:"event_id"`
	SessionID string `json:"session_id"`
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	DataRef   string `json:"data_ref"`
}
type DataSDK interface {
	Get(context.Context, string) ([]byte, error)
	Put(context.Context, string, string, []byte) (string, error)
}
type TaskFunc = func(context.Context, TaskContext, DataSDK) error

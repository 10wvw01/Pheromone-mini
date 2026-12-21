package taskapi

import "context"

type TaskContext struct {
	TaskID, GroupName, TaskName   string
	EventID, EventName, SessionID string
	Bucket, Key, DataRef          string
}
type DataSDK interface {
	Get(context.Context, string) ([]byte, error)
	Put(context.Context, string, string, []byte) (string, error)
}
type TaskFunc = func(context.Context, TaskContext, DataSDK) error

package taskapi

type ObjRef struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}
type PID struct {
	ProcessID string `json:"process_id"`
}
type Event struct {
	AppName  string    `json:"app_name"`
	Category string    `json:"category"`
	Type     string    `json:"type"`
	Objs     []*ObjRef `json:"objs"`
	Pid      *PID      `json:"pid"`
}
type Task struct {
	SoName   string    `json:"so_name"`
	FuncName string    `json:"func_name"`
	Objs     []*ObjRef `json:"objs"`
	Pid      *PID      `json:"pid"`
}
type Message struct {
	Msg  any       `json:"msg"`
	Objs []*ObjRef `json:"objs"`
	Pid  *PID      `json:"pid"`
}
type NotifyError struct {
	ObjRef ObjRef
	Cause  error
}
type Actor interface {
	OnMessage(m Message)
}
type FuncHandler = func(Task, *DataSDK) error
type MessageBuilder = func(Event, *DataSDK) (any, error)

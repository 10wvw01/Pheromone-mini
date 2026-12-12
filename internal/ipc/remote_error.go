package ipc

type RemoteError struct {
	Code    string
	Message string
}

// Error 格式化远端 IPC 错误。
// 返回：用于日志或调用方诊断的错误文本。
func (e *RemoteError) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

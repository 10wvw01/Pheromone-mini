//go:build linux

package ipc

import (
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"syscall"
)

// SendSharedDescriptor 在已授权的 Unix packet 控制连接上发送一个文件描述符。
// metadata 与描述符同包交付，可携带映射的代际和长度。调用方保留文件所有权。
func SendSharedDescriptor(conn *net.UnixConn, file *os.File, metadata []byte) error {
	if conn.LocalAddr().Network() != "unixpacket" || file == nil || len(metadata) == 0 {
		return errors.New("shared descriptor requires a Unix packet connection, a file and metadata")
	}
	rights := syscall.UnixRights(int(file.Fd()))
	n, control, err := conn.WriteMsgUnix(metadata, rights, nil)
	runtime.KeepAlive(file)
	if err != nil {
		return err
	}
	if n != len(metadata) || control != len(rights) {
		return errors.New("incomplete shared descriptor packet")
	}
	return nil
}

// ReceiveSharedDescriptor 从 Unix packet 控制连接接收一个文件描述符及其元数据。
// 描述符在接收时即标记 close-on-exec，成功时由调用方接管并关闭。
func ReceiveSharedDescriptor(conn *net.UnixConn, metadata []byte) (*os.File, int, error) {
	if conn.LocalAddr().Network() != "unixpacket" || len(metadata) == 0 {
		return nil, 0, errors.New("shared descriptor requires a Unix packet connection and metadata buffer")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, 0, err
	}
	// 容纳额外的描述符以便拒绝异常报文时关闭所有已接收的文件。
	control := make([]byte, syscall.CmsgSpace(32*4))
	var n, controlSize, flags int
	var recvErr error
	err = raw.Read(func(fd uintptr) bool {
		for {
			n, controlSize, flags, _, recvErr = syscall.Recvmsg(int(fd), metadata, control, syscall.MSG_CMSG_CLOEXEC)
			if recvErr != syscall.EINTR {
				return recvErr != syscall.EAGAIN
			}
		}
	})
	if err != nil {
		return nil, 0, err
	}
	if recvErr != nil {
		return nil, 0, recvErr
	}

	messages, err := syscall.ParseSocketControlMessage(control[:controlSize])
	if err != nil {
		return nil, 0, err
	}
	var fds []int
	for _, msg := range messages {
		if msg.Header.Level == syscall.SOL_SOCKET && msg.Header.Type == syscall.SCM_RIGHTS {
			rights, parseErr := syscall.ParseUnixRights(&msg)
			if parseErr != nil {
				for _, fd := range fds {
					_ = syscall.Close(fd)
				}
				return nil, 0, parseErr
			}
			fds = append(fds, rights...)
		}
	}
	if n == 0 || len(messages) != 1 || len(fds) != 1 || flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
		for _, fd := range fds {
			_ = syscall.Close(fd)
		}
		return nil, 0, fmt.Errorf("invalid shared descriptor packet: bytes=%d descriptors=%d flags=%x", n, len(fds), flags)
	}
	return os.NewFile(uintptr(fds[0]), "queue-shared-memory"), n, nil
}

package datapool

import (
	"encoding/binary"
	"net"

	"golang.org/x/sys/unix"
	"triggerEngine/mock/ipc"
)

// ackReadable checks the subscription without consuming the frame. The reader
// waits via Go's network poller. A contending Put only probes once.
func ackReadable(l *ipc.Link, wait bool) bool {
	c, ok := l.Conn.(*net.UnixConn)
	if !ok {
		return false
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return false
	}
	var ready bool
	peek := func(fd uintptr) bool {
		var b [4]byte
		for {
			n, _, err := unix.Recvfrom(int(fd), b[:], unix.MSG_PEEK|unix.MSG_DONTWAIT)
			if err == unix.EINTR {
				continue
			}
			if err != nil || n == 0 {
				return err != unix.EAGAIN
			}
			if n < len(b) {
				return false
			}
			size := int(binary.BigEndian.Uint32(b[:]))
			if size == 0 || size > l.Cfg.Control {
				return true // Invalid control frame. End the subscription.
			}
			// Header and payload can arrive in separate writes. Do not
			// delay other Put requests for a partial ACK.
			queued, err := unix.IoctlGetInt(int(fd), unix.TIOCINQ)
			ready = err == nil && queued >= len(b)+size
			return err != nil || ready
		}
	}
	if wait {
		err = raw.Read(peek)
	} else {
		err = raw.Control(func(fd uintptr) { peek(fd) })
	}
	return err == nil && ready
}

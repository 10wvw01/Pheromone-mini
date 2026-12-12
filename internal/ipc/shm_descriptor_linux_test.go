//go:build linux

package ipc

import (
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// TestReceiveSharedDescriptorRejectsInvalidPacket 校验控制报文与描述符的边界。
func TestReceiveSharedDescriptorRejectsInvalidPacket(t *testing.T) {
	addr := &net.UnixAddr{Name: filepath.Join(t.TempDir(), "control.sock"), Net: "unixpacket"}
	listener, err := net.ListenUnix("unixpacket", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	sender, err := net.DialUnix("unixpacket", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := listener.AcceptUnix()
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	for _, test := range []struct {
		name     string
		data     string
		fds      []int
		capacity int
	}{
		{name: "missing descriptor", data: "grant", capacity: 16},
		{name: "multiple descriptors", data: "grant", fds: []int{int(file.Fd()), int(file.Fd())}, capacity: 16},
		{name: "truncated metadata", data: "grant", fds: []int{int(file.Fd())}, capacity: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			var rights []byte
			if len(test.fds) != 0 {
				rights = syscall.UnixRights(test.fds...)
			}
			if _, _, err := sender.WriteMsgUnix([]byte(test.data), rights, nil); err != nil {
				t.Fatal(err)
			}
			got, _, err := ReceiveSharedDescriptor(receiver, make([]byte, test.capacity))
			if got != nil {
				_ = got.Close()
			}
			if err == nil {
				t.Fatal("accepted invalid shared descriptor packet")
			}
		})
	}

	if err := SendSharedDescriptor(sender, file, []byte("valid")); err != nil {
		t.Fatal(err)
	}
	metadata := make([]byte, 16)
	got, n, err := ReceiveSharedDescriptor(receiver, metadata)
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	if string(metadata[:n]) != "valid" {
		t.Fatalf("metadata = %q", metadata[:n])
	}
}

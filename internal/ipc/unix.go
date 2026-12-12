package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const maxUnixSocketPathBytes = 107

// ListenUnix creates a UDS listener after removing only a stale socket file.
// The caller must hold the owning process's flock before calling this method.
// ListenUnix 创建 Unix 套接字监听器。
// 参数：path 为要访问的文件或套接字路径；directoryMode 为os.FileMode 值；socketMode 为os.FileMode 值。
// 返回：监听器；操作失败原因，成功时为 nil。
func ListenUnix(path string, directoryMode, socketMode os.FileMode) (net.Listener, error) {
	return listenUnix(path, directoryMode, socketMode, -1)
}

// ListenUnixGroup 按指定组权限创建 Unix 套接字监听器。
// 参数：path 为要访问的文件或套接字路径；directoryMode 为os.FileMode 值；socketMode 为os.FileMode 值；groupName 为用于控制套接字访问的系统组名。
// 返回：监听器；操作失败原因，成功时为 nil。
func ListenUnixGroup(path string, directoryMode, socketMode os.FileMode, groupName string) (net.Listener, error) {
	group, err := user.LookupGroup(groupName)
	if err != nil {
		return nil, fmt.Errorf("ipc: resolve Unix socket group: %w", err)
	}
	gid, err := strconv.Atoi(group.Gid)
	if err != nil || gid < 0 {
		return nil, fmt.Errorf("ipc: invalid Unix socket group ID %q", group.Gid)
	}
	return listenUnix(path, directoryMode, socketMode, gid)
}

// listenUnix 检查套接字路径并绑定监听器。
// 参数：path 为要访问的文件或套接字路径；directoryMode 为os.FileMode 值；socketMode 为os.FileMode 值；gid 为系统组数字标识。
// 返回：监听器；操作失败原因，成功时为 nil。
func listenUnix(path string, directoryMode, socketMode os.FileMode, gid int) (net.Listener, error) {
	if path == "" || !filepath.IsAbs(path) || len(path) > maxUnixSocketPathBytes {
		return nil, fmt.Errorf("ipc: invalid Unix socket path %q", path)
	}
	if directoryMode.Perm() == 0 || socketMode.Perm() == 0 {
		return nil, errors.New("ipc: Unix socket directory and socket modes must be nonzero")
	}
	dir := filepath.Dir(path)
	if info, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(dir, directoryMode.Perm()); err != nil {
			return nil, fmt.Errorf("ipc: create socket directory: %w", err)
		}
		if gid != -1 {
			if err := os.Chown(dir, -1, gid); err != nil {
				return nil, fmt.Errorf("ipc: set new socket directory group: %w", err)
			}
		}
		if err := os.Chmod(dir, directoryMode.Perm()); err != nil {
			return nil, fmt.Errorf("ipc: set new socket directory mode: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("ipc: inspect socket directory: %w", err)
	} else {
		if !info.IsDir() || info.Mode().Perm() != directoryMode.Perm() {
			return nil, fmt.Errorf("ipc: existing socket directory %q is not a directory with configured permissions", dir)
		}
		if gid != -1 {
			stat, ok := info.Sys().(*syscall.Stat_t)
			if !ok || uint64(stat.Gid) != uint64(gid) {
				return nil, fmt.Errorf("ipc: existing socket directory %q has a different group", dir)
			}
		}
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("ipc: refusing to replace non-socket path %q", path)
		}
		conn, dialErr := net.DialTimeout("unix", path, 200*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("ipc: Unix socket is already active at %q", path)
		}
		// Only ECONNREFUSED proves that the socket has no listener. A
		// timeout or permission error does not justify unlinking it.
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return nil, fmt.Errorf("ipc: cannot confirm socket is stale: %w", dialErr)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("ipc: remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("ipc: inspect socket path: %w", err)
	}

	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("ipc: listen on Unix socket: %w", err)
	}
	if gid != -1 {
		if err := os.Chown(path, -1, gid); err != nil {
			_ = listener.Close()
			return nil, fmt.Errorf("ipc: set socket group: %w", err)
		}
	}
	if err := os.Chmod(path, socketMode.Perm()); err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("ipc: set socket mode: %w", err)
	}
	return listener, nil
}

// DialUnix 建立到 Unix 套接字的客户端连接。
// 参数：ctx 为控制等待、取消和截止时间的上下文；path 为要访问的文件或套接字路径；protocol 为ProtocolKind 值；maxFrameBytes 为允许的帧正文最大字节数。
// 返回：指向 Conn 的引用；操作失败原因，成功时为 nil。
func DialUnix(ctx context.Context, path string, protocol ProtocolKind, maxFrameBytes uint32) (*Conn, error) {
	if ctx == nil || path == "" || (protocol != NodeProtocol && protocol != QueueProtocol) {
		return nil, errors.New("ipc: invalid Unix dial arguments")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("ipc: dial %s socket %q: %w", protocol, path, err)
	}
	client, err := NewConn(conn, protocol, maxFrameBytes)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return client, nil
}

// ServeListener 接受连接并交给连接处理器。
// 参数：ctx 为控制等待、取消和截止时间的上下文；listener 为接受客户端连接的监听器；protocol 为ProtocolKind 值；maxFrameBytes 为允许的帧正文最大字节数；handler 为Handler 值。
// 返回：操作失败原因，成功时为 nil。
func ServeListener(ctx context.Context, listener net.Listener, protocol ProtocolKind, maxFrameBytes uint32, handler Handler) error {
	if ctx == nil || listener == nil || handler == nil {
		return errors.New("ipc: invalid ServeListener arguments")
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(serveCtx, func() { _ = listener.Close() })
	defer stopClose()
	defer listener.Close()

	var workers sync.WaitGroup
	for {
		conn, err := listener.Accept()
		if err != nil {
			cancel()
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				workers.Wait()
				return nil
			}
			workers.Wait()
			return fmt.Errorf("ipc: accept %s connection: %w", protocol, err)
		}
		workers.Add(1)
		go func(conn net.Conn) {
			defer workers.Done()
			_ = ServeConn(serveCtx, conn, protocol, maxFrameBytes, handler)
		}(conn)
	}
}

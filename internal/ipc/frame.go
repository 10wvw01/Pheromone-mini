// Package ipc implements the shared transport primitives for Node IPC and Queue IPC.
package ipc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const DefaultMaxFrameBytes uint32 = 4 << 20

var (
	ErrEmptyFrame  = errors.New("ipc: empty frame")
	ErrFrameTooBig = errors.New("ipc: frame exceeds configured maximum")
)

// ReadFrame reads one complete length-prefixed frame. It deliberately uses
// io.ReadFull because a stream read is not guaranteed to return a whole frame.
// ReadFrame 从流中读取完整长度头和帧正文。
// 参数：r 为从中读取字节的输入流；maxFrameBytes 为允许的帧正文最大字节数。
// 返回：完整帧正文及读取或长度校验错误。
func ReadFrame(r io.Reader, maxFrameBytes uint32) ([]byte, error) {
	maxFrameBytes = normalizeMaxFrameBytes(maxFrameBytes)

	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, fmt.Errorf("ipc: read frame header: %w", err)
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 {
		return nil, ErrEmptyFrame
	}
	if size > maxFrameBytes {
		return nil, fmt.Errorf("%w: got %d bytes, maximum %d", ErrFrameTooBig, size, maxFrameBytes)
	}

	body := make([]byte, int(size))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, fmt.Errorf("ipc: read frame body (%d bytes): %w", size, err)
	}
	return body, nil
}

// WriteFrame writes one complete frame and handles writers that perform
// partial writes. The frame body is the UTF-8 JSON message, not the prefix.
// WriteFrame 向流写入长度头和完整帧正文。
// 参数：w 为向其写入字节的输出流；body 为待解析或发送的消息正文；maxFrameBytes 为允许的帧正文最大字节数。
// 返回：操作失败原因，成功时为 nil。
func WriteFrame(w io.Writer, body []byte, maxFrameBytes uint32) error {
	maxFrameBytes = normalizeMaxFrameBytes(maxFrameBytes)
	if len(body) == 0 {
		return ErrEmptyFrame
	}
	if uint64(len(body)) > uint64(maxFrameBytes) || uint64(len(body)) > uint64(^uint32(0)) {
		return fmt.Errorf("%w: got %d bytes, maximum %d", ErrFrameTooBig, len(body), maxFrameBytes)
	}

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	if err := writeAll(w, header[:]); err != nil {
		return fmt.Errorf("ipc: write frame header: %w", err)
	}
	if err := writeAll(w, body); err != nil {
		return fmt.Errorf("ipc: write frame body: %w", err)
	}
	return nil
}

// normalizeMaxFrameBytes 为未指定的帧上限提供默认值。
// 参数：max 为该操作所述的数值。
// 返回：实际生效的最大帧正文长度。
func normalizeMaxFrameBytes(max uint32) uint32 {
	if max == 0 {
		return DefaultMaxFrameBytes
	}
	return max
}

// writeAll 循环处理短写直到全部字节送出。
// 参数：w 为向其写入字节的输出流；p 为该函数处理的字节数据。
// 返回：操作失败原因，成功时为 nil。
func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

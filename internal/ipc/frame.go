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

func normalizeMaxFrameBytes(max uint32) uint32 {
	if max == 0 {
		return DefaultMaxFrameBytes
	}
	return max
}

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

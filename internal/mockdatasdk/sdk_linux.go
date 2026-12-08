//go:build linux

// Package mockdatasdk is a demo SDK, not a production Data SDK ABI.
// Payloads are owned by the SDK and live independently of business PIDs.
package mockdatasdk

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"unsafe"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/shmqueue"
)

const (
	InputSize  = 10 * 1024
	OutputSize = 2 * InputSize
	headerSize = 80
	totalSize  = headerSize + InputSize + OutputSize
	magic      = uint64(0x504844454d4f3031)
)

var safe = regexp.MustCompile("^[a-zA-Z0-9_-]{1,48}$")

type SDK struct {
	Namespace string
	mu        sync.Mutex
	handles   map[unsafe.Pointer]string
}

type Result struct {
	InputBytes   int    `json:"input_bytes"`
	OutputBytes  int    `json:"output_bytes"`
	InputSHA256  string `json:"input_sha256"`
	OutputSHA256 string `json:"output_sha256"`
	Committed    bool   `json:"committed"`
}

func Name(namespace, session string) (string, error) {
	if !safe.MatchString(namespace) || !safe.MatchString(session) {
		return "", errors.New("invalid SDK namespace/session")
	}
	return "/" + namespace + "_data_" + session, nil
}

func marker(mem []byte, off int) *uint32 { return (*uint32)(unsafe.Pointer(&mem[off])) }

// Write creates one immutable input object for a unique session. The SDK
// retains the object until explicit offline cleanup, including after a crash.
func (s *SDK) Write(session string, input []byte) (unsafe.Pointer, error) {
	name, err := Name(s.Namespace, session)
	if err != nil || len(input) != InputSize {
		return nil, errors.New("invalid input object or length")
	}
	r, err := shmqueue.CreateRegion(name, totalSize)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	err = r.WithLock(func(mem []byte) error {
		binary.LittleEndian.PutUint64(mem[:8], magic)
		copy(mem[headerSize:headerSize+InputSize], input)
		hash := sha256.Sum256(input)
		copy(mem[16:48], hash[:])
		atomic.StoreUint32(marker(mem, 8), 1)
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Use a real, non-zero-size Go object as the SDK-owned local handle.
	// The scheduler neither interprets nor serializes this pointer.
	handle := unsafe.Pointer(new(byte))
	s.mu.Lock()
	if s.handles == nil {
		s.handles = make(map[unsafe.Pointer]string)
	}
	s.handles[handle] = name
	s.mu.Unlock()
	return handle, nil
}

func (s *SDK) ReleaseHandle(handle unsafe.Pointer) {
	s.mu.Lock()
	delete(s.handles, handle)
	s.mu.Unlock()
}

func (s *SDK) Encode(e contract.DataReadyEvent) (string, error) {
	expected, err := Name(s.Namespace, e.SessionID)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	ref, ok := s.handles[e.DataAddr]
	s.mu.Unlock()
	if !ok || ref != expected {
		return "", errors.New("unknown SDK handle or session mismatch")
	}
	return ref, nil
}

func validate(mem []byte) ([]byte, error) {
	if len(mem) != totalSize || binary.LittleEndian.Uint64(mem[:8]) != magic || atomic.LoadUint32(marker(mem, 8)) != 1 {
		return nil, errors.New("uncommitted or invalid SDK input")
	}
	in := mem[headerSize : headerSize+InputSize]
	hash := sha256.Sum256(in)
	if !bytes.Equal(hash[:], mem[16:48]) {
		return nil, errors.New("input checksum mismatch")
	}
	return in, nil
}

// Consume is an idempotent demo business operation. A crash before output
// commit leaves input intact; a repeat rewrites the same deterministic result.
func (s *SDK) Consume(task contract.TaskEnvelope) error {
	name, err := Name(s.Namespace, task.SessionID)
	if err != nil || name != task.DataRef {
		return errors.New("invalid SDK reference")
	}
	r, err := shmqueue.OpenRegion(name)
	if err != nil {
		return err
	}
	defer r.Close()
	return r.WithLock(func(mem []byte) error {
		in, err := validate(mem)
		if err != nil {
			return err
		}
		out := mem[headerSize+InputSize:]
		if atomic.LoadUint32(marker(mem, 12)) == 1 {
			h := sha256.Sum256(out)
			if !bytes.Equal(h[:], mem[48:80]) || !bytes.Equal(out[:InputSize], in) || !bytes.Equal(out[InputSize:], in) {
				return errors.New("committed output mismatch")
			}
			return nil
		}
		copy(out[:InputSize], in)
		copy(out[InputSize:], in)
		h := sha256.Sum256(out)
		copy(mem[48:80], h[:])
		atomic.StoreUint32(marker(mem, 12), 1)
		return nil
	})
}

func (s *SDK) Inspect(session string) (Result, error) {
	var result Result
	name, err := Name(s.Namespace, session)
	if err != nil {
		return result, err
	}
	r, err := shmqueue.OpenRegion(name)
	if err != nil {
		return result, err
	}
	defer r.Close()
	err = r.WithLock(func(mem []byte) error {
		in, err := validate(mem)
		if err != nil {
			return err
		}
		result.InputBytes, result.InputSHA256 = len(in), hex.EncodeToString(mem[16:48])
		if atomic.LoadUint32(marker(mem, 12)) != 1 {
			return nil
		}
		out := mem[headerSize+InputSize:]
		hash := sha256.Sum256(out)
		if !bytes.Equal(hash[:], mem[48:80]) || !bytes.Equal(out[:InputSize], in) || !bytes.Equal(out[InputSize:], in) {
			return fmt.Errorf("invalid committed result")
		}
		result.OutputBytes, result.OutputSHA256, result.Committed = len(out), hex.EncodeToString(hash[:]), true
		return nil
	})
	return result, err
}

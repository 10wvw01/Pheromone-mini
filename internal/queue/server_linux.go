//go:build linux

package queue

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	shmqueue "triggerEngine/internal/shmqueue"
)

var ErrAlreadyRunning = errors.New("queue notification server already running")

type QueueSpec struct {
	ID       string
	Name     string
	Capacity uint32
	MaxBytes uint32
}

type subscriber struct {
	queueID string
	conn    net.Conn
	wake    chan struct{}
	once    sync.Once
}

func (s *subscriber) close() { s.once.Do(func() { _ = s.conn.Close() }) }

type Server struct {
	socketPath string
	listener   net.Listener
	queues     map[string]*shmqueue.Queue
	mu         sync.Mutex
	subs       map[string]map[*subscriber]struct{}
	stop       chan struct{}
	stopOnce   sync.Once
	wg         sync.WaitGroup
}

func StartServer(socketPath string, specs []QueueSpec) (*Server, error) {
	if socketPath == "" || len(specs) == 0 {
		return nil, errors.New("socket path and at least one queue spec are required")
	}
	if err := os.MkdirAll(filepath.Dir(socketPath), 0700); err != nil {
		return nil, err
	}
	if conn, err := net.DialTimeout("unix", socketPath, 100*time.Millisecond); err == nil {
		_ = conn.Close()
		return nil, ErrAlreadyRunning
	}
	if info, err := os.Lstat(socketPath); err == nil && info.Mode()&os.ModeSocket == 0 {
		return nil, errors.New("refusing to remove non-socket path")
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("remove stale socket: %w", err)
	}

	queues := make(map[string]*shmqueue.Queue, len(specs))
	cleanup := func() {
		for _, q := range queues {
			_ = q.Close()
		}
	}
	for _, spec := range specs {
		if strings.TrimSpace(spec.ID) == "" || strings.ContainsAny(spec.ID, " \t\r\n") {
			cleanup()
			return nil, fmt.Errorf("invalid queue ID %q", spec.ID)
		}
		if _, exists := queues[spec.ID]; exists {
			cleanup()
			return nil, fmt.Errorf("duplicate queue ID %q", spec.ID)
		}
		q, err := openOrCreateQueue(spec)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("queue %s: %w", spec.ID, err)
		}
		queues[spec.ID] = q
	}

	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("listen unix socket: %w", err)
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		_ = ln.Close()
		cleanup()
		_ = os.Remove(socketPath)
		return nil, err
	}
	s := &Server{
		socketPath: socketPath,
		listener:   ln,
		queues:     queues,
		subs:       make(map[string]map[*subscriber]struct{}),
		stop:       make(chan struct{}),
	}
	s.wg.Add(2)
	go s.acceptLoop()
	go s.reaperLoop()
	return s, nil
}

func openOrCreateQueue(spec QueueSpec) (*shmqueue.Queue, error) {
	q, err := shmqueue.OpenQueue(spec.Name)
	if err == nil {
		capacity, maxBytes := q.Layout()
		if capacity != spec.Capacity || maxBytes != spec.MaxBytes {
			_ = q.Close()
			return nil, errors.New("existing shared queue layout differs from configuration")
		}
		return q, nil
	}
	if !errors.Is(err, syscall.ENOENT) {
		return nil, err
	}
	return shmqueue.CreateQueue(spec.Name, spec.Capacity, spec.MaxBytes)
}

func (s *Server) reaperLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			for queueID, q := range s.queues {
				ready, err := q.HasReady()
				if err == nil && ready {
					s.notify(queueID)
				}
			}
		}
	}
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.stop:
				return
			default:
			}
			if ne, ok := err.(net.Error); ok && ne.Temporary() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConn(conn)
		}()
	}
}

func (s *Server) handleConn(conn net.Conn) {
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) != 2 {
		_, _ = io.WriteString(conn, "ERR malformed request\n")
		_ = conn.Close()
		return
	}
	op, queueID := fields[0], fields[1]
	if _, ok := s.queues[queueID]; !ok {
		_, _ = io.WriteString(conn, "ERR unknown queue\n")
		_ = conn.Close()
		return
	}
	switch op {
	case "SUBSCRIBE":
		s.handleSubscribe(conn, reader, queueID)
	case "NOTIFY":
		n := s.notify(queueID)
		_, _ = fmt.Fprintf(conn, "OK %d\n", n)
		_ = conn.Close()
	default:
		_, _ = io.WriteString(conn, "ERR unknown operation\n")
		_ = conn.Close()
	}
}

func (s *Server) handleSubscribe(conn net.Conn, reader *bufio.Reader, queueID string) {
	sub := &subscriber{queueID: queueID, conn: conn, wake: make(chan struct{}, 1)}
	s.mu.Lock()
	if s.subs[queueID] == nil {
		s.subs[queueID] = make(map[*subscriber]struct{})
	}
	s.subs[queueID][sub] = struct{}{}
	s.mu.Unlock()
	if _, err := io.WriteString(conn, "OK SUBSCRIBED\n"); err != nil {
		s.removeSubscriber(sub)
		return
	}

	disconnected := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, reader)
		close(disconnected)
	}()
	for {
		select {
		case <-sub.wake:
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			_, err := io.WriteString(conn, "WAKE\n")
			_ = conn.SetWriteDeadline(time.Time{})
			if err != nil {
				s.removeSubscriber(sub)
				return
			}
		case <-disconnected:
			s.removeSubscriber(sub)
			return
		case <-s.stop:
			s.removeSubscriber(sub)
			return
		}
	}
}

func (s *Server) removeSubscriber(sub *subscriber) {
	s.mu.Lock()
	if set := s.subs[sub.queueID]; set != nil {
		delete(set, sub)
		if len(set) == 0 {
			delete(s.subs, sub.queueID)
		}
	}
	s.mu.Unlock()
	sub.close()
}

func (s *Server) notify(queueID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.subs[queueID]
	for sub := range set {
		select {
		case sub.wake <- struct{}{}:
		default: // Coalesce duplicate wakeups; queue state is the source of truth.
		}
	}
	return len(set)
}

func (s *Server) Close() error {
	s.stopOnce.Do(func() { close(s.stop) })
	_ = s.listener.Close()
	s.mu.Lock()
	for _, set := range s.subs {
		for sub := range set {
			sub.close()
		}
	}
	s.subs = make(map[string]map[*subscriber]struct{})
	s.mu.Unlock()
	s.wg.Wait()
	for _, q := range s.queues {
		_ = q.Close()
	}
	if err := os.Remove(s.socketPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

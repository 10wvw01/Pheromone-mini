//go:build linux

package notify

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

type Subscription struct {
	conn   net.Conn
	reader *bufio.Reader
}

func Subscribe(socketPath, queueID string) (*Subscription, error) {
	conn, err := net.DialTimeout("unix", socketPath, time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fprintf(conn, "SUBSCRIBE %s\n", queueID); err != nil {
		_ = conn.Close()
		return nil, err
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if strings.TrimSpace(line) != "OK SUBSCRIBED" {
		_ = conn.Close()
		return nil, fmt.Errorf("subscribe rejected: %s", strings.TrimSpace(line))
	}
	_ = conn.SetDeadline(time.Time{})
	return &Subscription{conn: conn, reader: reader}, nil
}

func (s *Subscription) Wait(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() { _ = s.conn.Close() })
	defer stop()
	line, err := s.reader.ReadString('\n')
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	if strings.TrimSpace(line) != "WAKE" {
		return fmt.Errorf("unexpected subscription event %q", strings.TrimSpace(line))
	}
	return nil
}

func (s *Subscription) Close() error {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.Close()
}

func Notify(socketPath, queueID string) (int, error) {
	conn, err := net.DialTimeout("unix", socketPath, time.Second)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := fmt.Fprintf(conn, "NOTIFY %s\n", queueID); err != nil {
		return 0, err
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(strings.TrimSpace(line))
	if len(fields) != 2 || fields[0] != "OK" {
		return 0, fmt.Errorf("notify rejected: %q", strings.TrimSpace(line))
	}
	n, err := strconv.Atoi(fields[1])
	return n, err
}

// Drain reads until the queue is empty. It is called after Subscribe and after each WAKE;
// the SHM queue, not the notification socket, is the source of truth.
func Drain(q *shmqueue.Queue) ([][]byte, error) {
	var messages [][]byte
	for {
		msg, err := q.Read()
		if err == shmqueue.ErrEmpty {
			return messages, nil
		}
		if err != nil {
			return nil, err
		}
		messages = append(messages, msg)
	}
}

// WaitForData subscribes first, scans SHM, then blocks on the UDS connection.
// This ordering closes the scan/subscribe lost-wakeup window.
func WaitForData(ctx context.Context, q *shmqueue.Queue, sub *Subscription) ([][]byte, error) {
	for {
		messages, err := Drain(q)
		if err != nil {
			return nil, err
		}
		if len(messages) > 0 {
			return messages, nil
		}
		if err := sub.Wait(ctx); err != nil {
			return nil, err
		}
	}
}

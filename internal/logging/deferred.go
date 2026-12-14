package logging

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
)

// A capture is explicitly bracketed by the E2E controller. Only known
// diagnostic INFO records are held; warnings, errors and control replies
// remain live. Overflow is counted and makes the capture fail validation.
const diagnosticCapacity = 4096

type diagnosticBinding struct {
	attrs []slog.Attr
	group string
}

type diagnosticEntry struct {
	handler *diagnosticHandler
	record  slog.Record
}

type diagnosticBuffer struct {
	mu      sync.Mutex
	active  atomic.Bool
	entries []diagnosticEntry
	dropped int
}

func (b *diagnosticBuffer) begin(capacity int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active.Load() {
		return false
	}
	if cap(b.entries) != capacity {
		b.entries = make([]diagnosticEntry, 0, capacity)
	}
	b.entries = b.entries[:0]
	b.dropped = 0
	b.active.Store(true)
	return true
}

func (b *diagnosticBuffer) hold(h *diagnosticHandler, r slog.Record) bool {
	if !b.active.Load() {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active.Load() {
		return false
	}
	if len(b.entries) == cap(b.entries) {
		b.dropped++
		return true
	}
	// Capture value slices before the producing goroutine can reuse them.
	// The selected messages otherwise carry immutable scalar/struct values.
	saved := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		saved.AddAttrs(snapshotAttr(a))
		return true
	})
	b.entries = append(b.entries, diagnosticEntry{handler: h, record: saved})
	return true
}

func snapshotAttr(a slog.Attr) slog.Attr {
	switch a.Value.Kind() {
	case slog.KindGroup:
		group := a.Value.Group()
		attrs := make([]slog.Attr, len(group))
		for i, value := range group {
			attrs[i] = snapshotAttr(value)
		}
		a.Value = slog.GroupValue(attrs...)
	case slog.KindAny:
		switch value := a.Value.Any().(type) {
		case []string:
			a.Value = slog.AnyValue(append([]string(nil), value...))
		case []int64:
			a.Value = slog.AnyValue(append([]int64(nil), value...))
		}
	}
	return a
}

func (b *diagnosticBuffer) end() ([]diagnosticEntry, int, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active.Load() {
		return nil, 0, false
	}
	b.active.Store(false)
	rows, dropped := b.entries, b.dropped
	b.entries, b.dropped = nil, 0
	return rows, dropped, true
}

// recycle releases references and reuses the preallocated capture storage.
// The controller cannot begin another capture until it receives the flush ACK.
func (b *diagnosticBuffer) recycle(rows []diagnosticEntry) {
	clear(rows)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.active.Load() && b.entries == nil {
		b.entries = rows[:0]
	}
}

type diagnosticHandler struct {
	next     slog.Handler
	buffer   *diagnosticBuffer
	bindings []diagnosticBinding
}

func deferredMessage(message string) bool {
	switch message {
	case "RESOURCE_INSUFFICIENT", "POOL_NO_CAPACITY",
		"Local admitted forwarded task", "Local acknowledged forwarded task",
		"Node transferred task", "Chain Pool.TryEnqueue", "Chain placeholder drained",
		"Chain cached snapshot", "Node accepted resource snapshot":
		return true
	default:
		return false
	}
}

// UnboundLevelStable advertises that adding task attributes cannot change Enabled.
func (h *diagnosticHandler) UnboundLevelStable() bool { return true }

func (h *diagnosticHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *diagnosticHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level == slog.LevelInfo && deferredMessage(r.Message) && h.buffer.hold(h, r) {
		return nil
	}
	return h.write(ctx, r)
}

func (h *diagnosticHandler) write(ctx context.Context, r slog.Record) error {
	next := h.next
	for _, binding := range h.bindings {
		if binding.group != "" {
			next = next.WithGroup(binding.group)
		} else {
			next = next.WithAttrs(append([]slog.Attr(nil), binding.attrs...))
		}
	}
	return next.Handle(ctx, r)
}

func (h *diagnosticHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	saved := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		saved[i] = snapshotAttr(a)
	}
	bindings := append([]diagnosticBinding(nil), h.bindings...)
	bindings = append(bindings, diagnosticBinding{attrs: saved})
	return &diagnosticHandler{next: h.next, buffer: h.buffer, bindings: bindings}
}

func (h *diagnosticHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	bindings := append([]diagnosticBinding(nil), h.bindings...)
	bindings = append(bindings, diagnosticBinding{group: name})
	return &diagnosticHandler{next: h.next, buffer: h.buffer, bindings: bindings}
}

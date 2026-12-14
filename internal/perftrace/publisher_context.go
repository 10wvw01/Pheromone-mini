package perftrace

import (
	"fmt"
	"strings"
	"sync"
)

// PublisherEvidence correlates one publisher's previous T03, current T01/T03,
// and sampled Linux execution context. Context sampling after T03 is reported
// separately so its diagnostic cost can be excluded from the next idle gap.
type PublisherEvidence struct {
	Actor                string `json:"actor"`
	Sequence             uint64 `json:"sequence"`
	Bucket               string `json:"bucket"`
	SessionID            string `json:"session_id"`
	T01NS                uint64 `json:"t01_ns"`
	T01ContextCaptureNS  uint64 `json:"t01_context_capture_ns"`
	PreviousT03NS        uint64 `json:"previous_t03_ns"`
	PreviousContextEndNS uint64 `json:"previous_context_end_ns"`
	PreviousBucket       string `json:"previous_bucket,omitempty"`
	PreviousSessionID    string `json:"previous_session_id,omitempty"`
	PreviousSequence     uint64 `json:"previous_sequence,omitempty"`
	PrecedingGapNS       uint64 `json:"preceding_gap_ns"`
	PrecedingGapNetNS    uint64 `json:"preceding_gap_net_ns"`
	InjectedDelayNS      uint64 `json:"injected_delay_ns"`
	T01TID               int    `json:"t01_tid"`
	T01CPU               int    `json:"t01_cpu"`
	PreviousT03TID       int    `json:"previous_t03_tid"`
	PreviousT03CPU       int    `json:"previous_t03_cpu"`
	T03NS                uint64 `json:"t03_ns"`
	T03TID               int    `json:"t03_tid"`
	T03CPU               int    `json:"t03_cpu"`
	T03ContextEndNS      uint64 `json:"t03_context_end_ns"`
	T03ContextCaptureNS  uint64 `json:"t03_context_capture_ns"`
	ContextError         string `json:"context_error,omitempty"`
}

// PublisherTracker must be owned by one long-lived publisher goroutine.
type PublisherTracker struct {
	actor string
	mu    sync.Mutex
	next  uint64
	last  PublisherEvidence
}

// PublisherOperation is the T01 snapshot plus its T03 completion.
type PublisherOperation struct {
	tracker  *PublisherTracker
	evidence PublisherEvidence
}

// NewPublisherTracker creates a per-publisher execution-history tracker.
func NewPublisherTracker(actor string) *PublisherTracker {
	return &PublisherTracker{actor: actor}
}

// Begin samples the publisher context before T01 and snapshots its previous T03.
func (p *PublisherTracker) Begin(bucket, session string, injectedDelayNS uint64) *PublisherOperation {
	captureStart := Now()
	tid, cpu, err := captureThreadContext()
	captureEnd := Now()
	var captureNS uint64
	if captureStart != 0 && captureEnd >= captureStart {
		captureNS = captureEnd - captureStart
	}
	p.mu.Lock()
	p.next++
	e := PublisherEvidence{
		Actor: p.actor, Sequence: p.next, Bucket: bucket, SessionID: session,
		InjectedDelayNS: injectedDelayNS, T01TID: tid, T01CPU: cpu,
		T01ContextCaptureNS: captureNS,
		PreviousT03TID:      -1, PreviousT03CPU: -1,
	}
	if p.last.T03NS != 0 {
		e.PreviousT03NS = p.last.T03NS
		e.PreviousContextEndNS = p.last.T03ContextEndNS
		e.PreviousBucket = p.last.Bucket
		e.PreviousSessionID = p.last.SessionID
		e.PreviousSequence = p.last.Sequence
		e.PreviousT03TID = p.last.T03TID
		e.PreviousT03CPU = p.last.T03CPU
	}
	p.mu.Unlock()
	if err != nil {
		e.ContextError = err.Error()
	}
	return &PublisherOperation{tracker: p, evidence: e}
}

// SetStart fixes the actual DataSDK T01 boundary and derives both gap measures.
func (o *PublisherOperation) SetStart(t01 uint64) {
	if o == nil {
		return
	}
	o.evidence.T01NS = t01
	if o.evidence.PreviousT03NS != 0 && t01 >= o.evidence.PreviousT03NS {
		o.evidence.PrecedingGapNS = t01 - o.evidence.PreviousT03NS
	}
	if o.evidence.PreviousContextEndNS != 0 && t01 >= o.evidence.PreviousContextEndNS {
		gap := t01 - o.evidence.PreviousContextEndNS
		if gap >= o.evidence.T01ContextCaptureNS {
			o.evidence.PrecedingGapNetNS = gap - o.evidence.T01ContextCaptureNS
		}
	}
}

// Evidence returns the immutable T01 snapshot for T01/T02 trace records.
func (o *PublisherOperation) Evidence() *PublisherEvidence {
	if o == nil {
		return nil
	}
	e := o.evidence
	return &e
}

// Complete samples OS context after the exact T03 timestamp and advances history.
func (o *PublisherOperation) Complete(t03 uint64) *PublisherEvidence {
	if o == nil {
		return nil
	}
	tid, cpu, err := captureThreadContext()
	sampleEnd := Now()
	e := o.evidence
	e.T03NS, e.T03TID, e.T03CPU = t03, tid, cpu
	e.T03ContextEndNS = sampleEnd
	if t03 != 0 && sampleEnd >= t03 {
		e.T03ContextCaptureNS = sampleEnd - t03
	}
	if err != nil {
		if e.ContextError != "" {
			e.ContextError = strings.Join([]string{e.ContextError, err.Error()}, "; ")
		} else {
			e.ContextError = err.Error()
		}
	}
	if sampleEnd == 0 {
		message := "publisher context end timestamp unavailable"
		if e.ContextError != "" {
			e.ContextError = fmt.Sprintf("%s; %s", e.ContextError, message)
		} else {
			e.ContextError = message
		}
	}
	o.tracker.mu.Lock()
	o.tracker.last = e
	o.tracker.mu.Unlock()
	return &e
}

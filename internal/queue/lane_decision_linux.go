package queue

import (
	"encoding/binary"
	"encoding/json"
	"triggerEngine/internal/perftrace"
)

const (
	decisionWrite   = "WRITE"
	decisionReceive = "RECEIVE"
	decisionRenew   = "RENEW"
	decisionSettle  = "SETTLE"
)

// A lane decision is written beside its Request Ledger response before
// publishing any externally visible slot transition. Replay is idempotent.
type laneDecision struct {
	Operation    string
	QueueID      string
	Generation   uint64
	Index        uint32
	SlotSequence uint64
	Attempt      uint32
	Deadline     uint64
	LeaseVersion uint64
	Owner        [16]byte
	Terminal     uint32
	ReasonCode   string
}

type laneCommit func(laneDecision, any) error

func (s *queueStorage) applyLaneDecision(decision laneDecision) error {
	return s.applyTracedDecision(decision, perftrace.Record{})
}

func (s *queueStorage) applyTracedDecision(decision laneDecision, record perftrace.Record) error {
	lane := s.outputs[decision.QueueID]
	if decision.QueueID == TaskInputQueueID {
		lane = s.input
	}
	if lane == nil || lane.layout.generation != decision.Generation {
		return queueError(CodeQueueRecoveryFailed, "Request Ledger decision references an unknown queue generation")
	}
	return lane.applyDecision(decision, record)
}

func (l *laneMemory) applyDecision(d laneDecision, record perftrace.Record) error {
	row, err := l.slot(d.Index)
	if err != nil {
		return err
	}
	if d.SlotSequence == 0 || binary.LittleEndian.Uint64(row[slotSequenceOffset:]) != d.SlotSequence {
		return queueError(CodeQueueRecoveryFailed, "Request Ledger decision references a different slot sequence")
	}
	state := loadState(row)
	switch d.Operation {
	case decisionWrite:
		if _, _, err := checkSlotPayload(row); err != nil {
			return err
		}
		if state == SlotWriting {
			stage := ""
			if record.TaskID != "" {
				stage = "T10"
			}
			if err := l.publishSlotTraced(d.Index, stage, record); err != nil {
				return err
			}
		} else if state != SlotReady {
			return queueError(CodeQueueRecoveryFailed, "cannot publish Request Ledger write")
		}
		binary.LittleEndian.PutUint64(l.data[64:72], max(d.SlotSequence, binary.LittleEndian.Uint64(l.data[64:72])))
	case decisionReceive:
		if d.Attempt == 0 || d.Deadline == 0 || d.LeaseVersion != 1 ||
			(state == SlotReady && slotAttempt(row) != d.Attempt-1) ||
			(state == SlotLeased && slotAttempt(row) != d.Attempt) ||
			(state != SlotReady && state != SlotLeased) {
			return queueError(CodeQueueRecoveryFailed, "cannot publish Request Ledger receive")
		}
		setLeaseDeadline(row, d.Deadline)
		binary.LittleEndian.PutUint64(row[leaseVersionOffset:], d.LeaseVersion)
		copy(row[leaseOwnerStart:leaseOwnerEnd], d.Owner[:])
		publishLease(row, d.Attempt)
		if record.Delivery != "" {
			perftrace.Detail(receiveStage(d.QueueID)+".leased", record)
		}
	case decisionRenew:
		version := binary.LittleEndian.Uint64(row[leaseVersionOffset:])
		if state != SlotLeased || slotAttempt(row) != d.Attempt || d.Deadline == 0 ||
			(d.LeaseVersion != version && d.LeaseVersion-1 != version) {
			return queueError(CodeQueueRecoveryFailed, "cannot publish Request Ledger renewal")
		}
		setLeaseDeadline(row, d.Deadline)
		binary.LittleEndian.PutUint64(row[leaseVersionOffset:], d.LeaseVersion)
	case decisionSettle:
		if slotAttempt(row) != d.Attempt || (state != SlotLeased && state != d.Terminal) ||
			(d.Terminal != SlotAcked && d.Terminal != SlotRejected) {
			return queueError(CodeQueueRecoveryFailed, "cannot publish Request Ledger settlement")
		}
		commitSettlement(row, d.Terminal, d.ReasonCode)
		if record.Delivery != "" && d.Terminal == SlotAcked {
			perftrace.Detail("D14.settled", record)
		}
	default:
		return queueError(CodeQueueRecoveryFailed, "unknown Request Ledger lane decision")
	}
	return nil
}

func (s *queueStorage) commitLaneDecision(ticket ledgerTicket, requestID string) laneCommit {
	return func(decision laneDecision, result any) error {
		var record perftrace.Record
		if perftrace.Enabled() {
			record = perftrace.Record{Request: requestID, Queue: decision.QueueID, Generation: decision.Generation,
				Attempt: decision.Attempt, Sequence: decision.SlotSequence}
			switch result := result.(type) {
			case WriteResult:
				record.TaskID = result.TaskID
			case Delivery:
				record.TaskID, record.Delivery = result.Task.TaskID, result.DeliveryID
			case SettlementResult:
				record.Delivery = result.DeliveryID
			}
		}
		perftrace.Detail("D05.decision_start", record)
		payload, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if err := writeLedgerResponse(ticket.row, ledgerResponse{Payload: payload, Decision: &decision}, ledgerPrepared); err != nil {
			return err
		}
		perftrace.Detail("D05.decision_prepared", record)
		if err := s.applyTracedDecision(decision, record); err != nil {
			return err
		}
		storeState(ticket.row, ledgerResolved)
		s.ledger.advance(ticket.client)
		perftrace.Detail("D05.decision_end", record)
		return nil
	}
}

func (s *queueStorage) recoverLaneDecisions() error {
	l := s.ledger
	for i := 0; i < l.layout.clients; i++ {
		client := l.data[i*l.layout.clientSize : (i+1)*l.layout.clientSize]
		if loadState(client) != ledgerClientActive {
			continue
		}
		for j := 0; j < l.layout.entries; j++ {
			row := l.record(client, j)
			if loadState(row) != ledgerPrepared {
				continue
			}
			response, err := readLedgerResponse(row)
			if err != nil {
				return err
			}
			if err := s.applyLaneDecision(*response.Decision); err != nil {
				return err
			}
			storeState(row, ledgerResolved)
		}
		l.advance(client)
	}
	return nil
}

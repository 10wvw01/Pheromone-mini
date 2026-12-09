package queue

import (
	"errors"
	"testing"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
)

func TestRequestLedgerPersistsResultsAndWatermark(t *testing.T) {
	cfg := testStorageConfig(t, "ledger")
	cfg.Message.MaxFrameBytes = 2048
	cfg.Idempotency = config.IdempotencyConfig{
		MaxClientInstances: 1, RequestResultCacheEntriesPerClient: 2, MaxOutstandingRequestsPerClient: 2,
		MaxRequestSequenceWindow: 4, RequestResultRetentionMS: 100,
	}
	storage, err := openQueueStorage(cfg, controlIdentity{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = storage.close() }()
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		t.Fatal(err)
	}
	ledger := storage.ledger
	req := ipc.IncomingRequest{
		ClientInstanceID: "client", RequestSequence: 1, RequestCreatedMonotonicRawNS: now,
		MessageType: "TRY_WRITE", Payload: []byte(`{"task":"original"}`),
	}
	first, result, err := ledger.admit(req, now)
	if err != nil || result != nil {
		t.Fatalf("admit first = %+v, %v", result, err)
	}
	secondReq := req
	secondReq.RequestSequence = 2
	second, _, err := ledger.admit(secondReq, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.resolve(second, ledgerResponse{ErrorCode: CodeQueueFull}); err != nil {
		t.Fatal(err)
	}
	assertCode := func(err error, want string) {
		t.Helper()
		var qerr *Error
		if !errors.As(err, &qerr) || qerr.Code != want {
			t.Fatalf("error = %v, want %s", err, want)
		}
	}
	thirdReq := req
	thirdReq.RequestSequence = 3
	_, _, err = ledger.admit(thirdReq, now)
	assertCode(err, CodeRequestLedgerFull)
	conflict := req
	conflict.Payload = []byte(`{"task":"different"}`)
	_, _, err = ledger.admit(conflict, now)
	assertCode(err, CodeRequestIDConflict)

	if err := ledger.resolve(first, ledgerResponse{Payload: []byte(`{"accepted":true}`)}); err != nil {
		t.Fatal(err)
	}
	if err := storage.close(); err != nil {
		t.Fatal(err)
	}
	next, err := openQueueStorage(cfg, controlIdentity{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	storage = next
	ledger = storage.ledger
	_, result, err = ledger.admit(req, now)
	if err != nil || result == nil || string(result.Payload) != `{"accepted":true}` {
		t.Fatalf("replay after reopen = %+v, %v", result, err)
	}
	_, result, err = ledger.admit(secondReq, now)
	if err != nil || result == nil || result.ErrorCode != CodeQueueFull {
		t.Fatalf("replay known backpressure = %+v, %v", result, err)
	}
	if _, _, err := ledger.admit(thirdReq, now); err != nil {
		t.Fatal(err)
	}
	_, _, err = ledger.admit(req, now)
	assertCode(err, CodeRequestExpired)
	far := req
	far.RequestSequence = 8
	_, _, err = ledger.admit(far, now)
	assertCode(err, CodeRequestSequenceOutOfRange)
	late := now + 101_000_000
	_, _, err = ledger.admit(secondReq, late)
	assertCode(err, CodeRequestExpired)
}

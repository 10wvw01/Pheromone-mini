package queue

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"math"
	"unicode/utf8"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
)

const (
	ledgerClientHeader        = 112
	ledgerRecordHeader        = 72
	ledgerClientActive uint32 = 1
	ledgerReserved     uint32 = 1
	ledgerResolved     uint32 = 2
	ledgerPrepared     uint32 = 3
)

type requestLedgerLayout struct {
	clients, entries, clientSize, recordSize int
	retentionNS, outstanding, window         uint64
}

// ledgerLayout 计算请求账本共享区布局。
// 参数：cfg 为用于本次操作的配置。
// 返回：requestLedgerLayout 值；操作失败原因，成功时为 nil。
func ledgerLayout(cfg config.QueueProcessConfig) (requestLedgerLayout, error) {
	c := cfg.Idempotency
	if c == (config.IdempotencyConfig{}) {
		return requestLedgerLayout{}, nil
	}
	if c.RequestResultRetentionMS == 0 || c.RequestResultRetentionMS > math.MaxUint64/1_000_000 ||
		c.MaxClientInstances == 0 || c.MaxOutstandingRequestsPerClient == 0 ||
		c.MaxOutstandingRequestsPerClient > c.RequestResultCacheEntriesPerClient ||
		c.MaxRequestSequenceWindow <= c.MaxOutstandingRequestsPerClient ||
		cfg.Message.MaxFrameBytes == 0 || cfg.Message.MaxFrameBytes > math.MaxUint32 {
		return requestLedgerLayout{}, queueError(CodeInvalidArgument, "invalid Queue Request Ledger bounds")
	}
	recordSize := (cfg.Message.MaxFrameBytes + ledgerRecordHeader + 512 + 7) &^ 7
	if c.RequestResultCacheEntriesPerClient > (math.MaxInt-ledgerClientHeader)/recordSize {
		return requestLedgerLayout{}, queueError(CodeInvalidArgument, "Queue Request Ledger client layout overflows")
	}
	clientSize := ledgerClientHeader + c.RequestResultCacheEntriesPerClient*recordSize
	if c.MaxClientInstances > math.MaxInt/clientSize {
		return requestLedgerLayout{}, queueError(CodeInvalidArgument, "Queue Request Ledger layout overflows")
	}
	return requestLedgerLayout{
		clients: int(c.MaxClientInstances), entries: int(c.RequestResultCacheEntriesPerClient),
		clientSize: int(clientSize), recordSize: int(recordSize), retentionNS: c.RequestResultRetentionMS * 1_000_000,
		outstanding: c.MaxOutstandingRequestsPerClient, window: c.MaxRequestSequenceWindow,
	}, nil
}

type requestLedger struct {
	data   []byte
	layout requestLedgerLayout
}

type ledgerTicket struct {
	client, row []byte
}

type ledgerResponse struct {
	Decision     *laneDecision   `json:"decision,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
}

// admit runs under the service transaction lock. A new client starts at the
// first sequence observed on the ordered connection, which also permits an
// idle, expired client to reconnect with its current sequence.
// admit 根据客户端水位、请求标识和容量判定受理结果。
// 参数：req 为本次调用的请求；now 为用于计算时效的当前时间。
// 返回：受理票据、已处理请求的缓存响应及拒绝受理的错误；新请求没有缓存响应。
func (l *requestLedger) admit(req ipc.IncomingRequest, now uint64) (ledgerTicket, *ledgerResponse, error) {
	created := req.RequestCreatedMonotonicRawNS
	clientID := req.ClientInstanceID
	if len(clientID) == 0 || len(clientID) > 80 || !utf8.ValidString(clientID) || req.RequestSequence == 0 {
		return ledgerTicket{}, nil, queueError(CodeInvalidArgument, "invalid Request Ledger client or sequence")
	}
	if created == 0 || created > now || now-created > l.layout.retentionNS {
		return ledgerTicket{}, nil, queueError(CodeRequestExpired, "request timestamp outside retention window")
	}
	client := l.client(clientID)
	if client == nil {
		l.expireClients(now)
		client = l.allocateClient(clientID, req.RequestSequence-1, now)
		if client == nil {
			return ledgerTicket{}, nil, queueError(CodeRequestLedgerFull, "no room for another Queue client")
		}
	}
	l.advance(client)
	through := binary.LittleEndian.Uint64(client[8:16])
	if req.RequestSequence > through && req.RequestSequence-through > l.layout.window {
		return ledgerTicket{}, nil, queueError(CodeRequestSequenceOutOfRange, "request sequence outside the admissible window")
	}
	fingerprint := requestFingerprint(req)
	// 扫描账本时同时寻找重放记录、空条目和允许淘汰的已完成记录。
	var free, evict []byte
	var pending uint64
	for i := 0; i < l.layout.entries; i++ {
		row := l.record(client, i)
		state := loadState(row)
		if state == 0 {
			free = row
			continue
		}
		seq := binary.LittleEndian.Uint64(row[8:16])
		if seq == req.RequestSequence {
			if !bytes.Equal(row[24:56], fingerprint[:]) {
				return ledgerTicket{}, nil, queueError(CodeRequestIDConflict, "RequestID already has different content")
			}
			ticket := ledgerTicket{client: client, row: row}
			if state != ledgerResolved {
				return ticket, nil, nil
			}
			response, err := readLedgerResponse(row)
			return ticket, response, err
		}
		if state != ledgerResolved {
			pending++
		} else if seq <= through && (evict == nil || seq < binary.LittleEndian.Uint64(evict[8:16])) {
			evict = row
		}
	}
	// 序号已经落到完成水位内却找不到结果时，旧请求已过期。
	if req.RequestSequence <= through {
		return ledgerTicket{}, nil, queueError(CodeRequestExpired, "request result has been evicted")
	}
	if free == nil {
		free = evict
	}
	if pending >= l.layout.outstanding || free == nil {
		return ledgerTicket{}, nil, queueError(CodeRequestLedgerFull, "no room for another pending Queue request")
	}
	// Only already-resolved results below the watermark can be evicted.
	storeState(free, 0)
	clear(free[4:ledgerRecordHeader])
	binary.LittleEndian.PutUint64(free[8:16], req.RequestSequence)
	binary.LittleEndian.PutUint64(free[16:24], created)
	copy(free[24:56], fingerprint[:])
	binary.LittleEndian.PutUint32(free[4:8], crc32.Checksum(free[8:56], controlChecksumTable))
	binary.LittleEndian.PutUint64(client[16:24], now)
	storeState(free, ledgerReserved)
	return ledgerTicket{client: client, row: free}, nil, nil
}

// requestFingerprint 生成请求内容的指纹。
// 参数：req 为本次调用的请求。
// 返回：用于判断请求内容冲突的 SHA-256 指纹。
func requestFingerprint(req ipc.IncomingRequest) [32]byte {
	hash := sha256.New()
	var timestamp [8]byte
	binary.LittleEndian.PutUint64(timestamp[:], req.RequestCreatedMonotonicRawNS)
	hash.Write(timestamp[:])
	hash.Write([]byte(req.MessageType))
	hash.Write([]byte{0})
	hash.Write(req.Payload)
	return [32]byte(hash.Sum(nil))
}

// record 定位请求账本记录。
// 参数：client 为该函数处理的字节数据；index 为条目索引。
// 返回：请求记录在账本映射内的字节视图。
func (l *requestLedger) record(client []byte, index int) []byte {
	offset := ledgerClientHeader + index*l.layout.recordSize
	return client[offset : offset+l.layout.recordSize]
}

// client 定位客户端账本记录。
// 参数：id 为当前记录或对象的标识。
// 返回：该函数处理的字节数据。
func (l *requestLedger) client(id string) []byte {
	for i := 0; i < l.layout.clients; i++ {
		row := l.data[i*l.layout.clientSize : (i+1)*l.layout.clientSize]
		if loadState(row) == ledgerClientActive &&
			int(binary.LittleEndian.Uint32(row[24:28])) == len(id) && string(row[32:32+len(id)]) == id {
			return row
		}
	}
	return nil
}

// allocateClient 在账本中分配客户端记录。
// 参数：id 为当前记录或对象的标识；base 为该操作所述的数值；now 为用于计算时效的当前时间。
// 返回：分配出的客户端记录视图；容量耗尽时为 nil。
func (l *requestLedger) allocateClient(id string, base, now uint64) []byte {
	for i := 0; i < l.layout.clients; i++ {
		row := l.data[i*l.layout.clientSize : (i+1)*l.layout.clientSize]
		if loadState(row) != 0 {
			continue
		}
		clear(row[4:ledgerClientHeader])
		for i := 0; i < l.layout.entries; i++ {
			storeState(l.record(row, i), 0)
		}
		binary.LittleEndian.PutUint64(row[8:16], base)
		binary.LittleEndian.PutUint64(row[16:24], now)
		binary.LittleEndian.PutUint32(row[24:28], uint32(len(id)))
		copy(row[32:112], id)
		binary.LittleEndian.PutUint32(row[4:8], crc32.Checksum(row[24:112], controlChecksumTable))
		storeState(row, ledgerClientActive)
		return row
	}
	return nil
}

// expireClients 清理可过期的客户端记录。
// 参数：now 为用于计算时效的当前时间。
// 返回：本轮是否清除了过期客户端记录。
func (l *requestLedger) expireClients(now uint64) bool {
	released := false
	for i := 0; i < l.layout.clients; i++ {
		client := l.data[i*l.layout.clientSize : (i+1)*l.layout.clientSize]
		if loadState(client) != ledgerClientActive {
			continue
		}
		last := binary.LittleEndian.Uint64(client[16:24])
		pending := false
		for i := 0; i < l.layout.entries; i++ {
			row := l.record(client, i)
			switch loadState(row) {
			case ledgerPrepared:
				pending = true
			case ledgerReserved:
				created := binary.LittleEndian.Uint64(row[16:24])
				if now <= created || now-created <= l.layout.retentionNS {
					pending = true
					continue
				}
				response := ledgerResponse{ErrorCode: CodeRequestExpired, ErrorMessage: "unresolved request expired"}
				if err := l.resolve(ledgerTicket{client: client, row: row}, response); err != nil {
					pending = true
					continue
				}
				released = true
			}
		}
		if !pending && now > last && now-last > l.layout.retentionNS {
			storeState(client, 0)
			released = true
		}
	}
	return released
}

// resolve 把请求结果提交到持久账本。
// 参数：ticket 为账本受理请求后生成的提交凭证；response 为需要发送或填充的响应。
// 返回：操作失败原因，成功时为 nil。
func (l *requestLedger) resolve(ticket ledgerTicket, response ledgerResponse) error {
	if err := writeLedgerResponse(ticket.row, response, ledgerResolved); err != nil {
		return err
	}
	l.advance(ticket.client)
	return nil
}

// writeLedgerResponse 将结果编码到响应记录。
// 参数：row 为当前持久记录的字节视图；response 为需要发送或填充的响应；state 为读取或发布的状态值。
// 返回：操作失败原因，成功时为 nil。
func writeLedgerResponse(row []byte, response ledgerResponse, state uint32) error {
	payload, err := json.Marshal(response)
	if err != nil {
		return err
	}
	if len(payload) > len(row)-ledgerRecordHeader {
		return queueError(CodeMessageTooLarge, "Queue response exceeds Request Ledger record")
	}
	if loadState(row) != ledgerReserved {
		return queueError(CodeQueueRecoveryFailed, "invalid Request Ledger resolve transition")
	}
	binary.LittleEndian.PutUint32(row[56:60], uint32(len(payload)))
	binary.LittleEndian.PutUint32(row[60:64], crc32.Checksum(payload, controlChecksumTable))
	copy(row[ledgerRecordHeader:], payload)
	storeState(row, state)
	return nil
}

// readLedgerResponse 从记录解码可重放的响应。
// 参数：row 为当前持久记录的字节视图。
// 返回：指向 ledgerResponse 的引用；操作失败原因，成功时为 nil。
func readLedgerResponse(row []byte) (*ledgerResponse, error) {
	n := binary.LittleEndian.Uint32(row[56:60])
	if n == 0 || uint64(n) > uint64(len(row)-ledgerRecordHeader) {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger response length")
	}
	payload := row[ledgerRecordHeader : ledgerRecordHeader+int(n)]
	if crc32.Checksum(payload, controlChecksumTable) != binary.LittleEndian.Uint32(row[60:64]) {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger response CRC32C")
	}
	var response ledgerResponse
	if err := json.Unmarshal(payload, &response); err != nil {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger response: %v", err)
	}
	return &response, nil
}

// advance 推进客户端已确认请求水位。
// 参数：client 为该函数处理的字节数据。
func (l *requestLedger) advance(client []byte) {
	through := binary.LittleEndian.Uint64(client[8:16])
	for through != math.MaxUint64 {
		found := false
		for i := 0; i < l.layout.entries; i++ {
			row := l.record(client, i)
			if loadState(row) == ledgerResolved && binary.LittleEndian.Uint64(row[8:16]) == through+1 {
				found = true
				break
			}
		}
		if !found {
			return
		}
		through++
		binary.LittleEndian.PutUint64(client[8:16], through)
	}
}

// openRequestLedger 打开或创建持久请求账本。
// 参数：region 为该函数处理的字节数据；layout 为requestLedgerLayout 值。
// 返回：指向 requestLedger 的引用；操作失败原因，成功时为 nil。
func openRequestLedger(region []byte, layout requestLedgerLayout) (*requestLedger, error) {
	if len(region) != layout.clients*layout.clientSize {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger region size")
	}
	ledger := &requestLedger{data: region, layout: layout}
	clients := make(map[string]struct{})
	for i := 0; i < layout.clients; i++ {
		client := region[i*layout.clientSize : (i+1)*layout.clientSize]
		if loadState(client) == 0 {
			continue
		}
		n := binary.LittleEndian.Uint32(client[24:28])
		if loadState(client) != ledgerClientActive || n == 0 || n > 80 ||
			binary.LittleEndian.Uint32(client[4:8]) != crc32.Checksum(client[24:112], controlChecksumTable) {
			return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger client record")
		}
		id := string(client[32 : 32+n])
		if _, duplicate := clients[id]; duplicate {
			return nil, queueError(CodeQueueRecoveryFailed, "duplicate Request Ledger client")
		}
		clients[id] = struct{}{}
		sequences := make(map[uint64]struct{})
		for j := 0; j < layout.entries; j++ {
			row := ledger.record(client, j)
			state := loadState(row)
			if state == 0 {
				continue
			}
			seq := binary.LittleEndian.Uint64(row[8:16])
			if seq == 0 || state != ledgerReserved && state != ledgerResolved && state != ledgerPrepared ||
				binary.LittleEndian.Uint32(row[4:8]) != crc32.Checksum(row[8:56], controlChecksumTable) {
				return nil, queueError(CodeQueueRecoveryFailed, "invalid Request Ledger request record")
			}
			if _, duplicate := sequences[seq]; duplicate {
				return nil, queueError(CodeQueueRecoveryFailed, "duplicate Request Ledger sequence")
			}
			sequences[seq] = struct{}{}
			if state != ledgerReserved {
				response, err := readLedgerResponse(row)
				if err != nil {
					return nil, err
				}
				if state == ledgerPrepared && response.Decision == nil {
					return nil, queueError(CodeQueueRecoveryFailed, "prepared Request Ledger record has no decision")
				}
			}
		}
		ledger.advance(client)
	}
	return ledger, nil
}

// bindTransfer 将账本请求绑定到转移日志。
// 参数：ticket 为账本受理请求后生成的提交凭证；record 为需要读取、写入或重放的记录。
// 返回：操作失败原因，成功时为 nil。
func (l *requestLedger) bindTransfer(ticket ledgerTicket, record *transferRecord) error {
	for i := 0; i < l.layout.clients; i++ {
		client := l.data[i*l.layout.clientSize : (i+1)*l.layout.clientSize]
		if &client[0] != &ticket.client[0] {
			continue
		}
		for j := 0; j < l.layout.entries; j++ {
			if &l.record(client, j)[0] != &ticket.row[0] {
				continue
			}
			if uint64(i) >= math.MaxUint32 || uint64(j) > math.MaxUint32 {
				return queueError(CodeQueueRecoveryFailed, "Transfer Request Ledger index exceeds ABI")
			}
			record.requestClientIndex = uint32(i) + 1
			record.requestRecordIndex = uint32(j)
			record.requestSequence = binary.LittleEndian.Uint64(ticket.row[8:16])
			record.requestFingerprint = [32]byte(ticket.row[24:56])
			return nil
		}
	}
	return queueError(CodeQueueRecoveryFailed, "Transfer Request Ledger ticket is missing")
}

// resolveTransfer 将转移结果归入关联请求记录。
// 参数：record 为需要读取、写入或重放的记录；result 为当前操作结果。
// 返回：操作失败原因，成功时为 nil。
func (l *requestLedger) resolveTransfer(record transferRecord, result TransferResult) error {
	if record.requestClientIndex == 0 {
		return nil
	}
	i, j := uint64(record.requestClientIndex-1), uint64(record.requestRecordIndex)
	if i >= uint64(l.layout.clients) || j >= uint64(l.layout.entries) || record.requestSequence == 0 {
		return queueError(CodeQueueRecoveryFailed, "invalid Transfer Request Ledger reference")
	}
	client := l.data[int(i)*l.layout.clientSize : (int(i)+1)*l.layout.clientSize]
	if loadState(client) != ledgerClientActive {
		return nil
	}
	row := l.record(client, int(j))
	if loadState(row) != ledgerReserved || binary.LittleEndian.Uint64(row[8:16]) != record.requestSequence ||
		[32]byte(row[24:56]) != record.requestFingerprint {
		return nil
	}
	payload, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return l.resolve(ledgerTicket{client: client, row: row}, ledgerResponse{Payload: payload})
}

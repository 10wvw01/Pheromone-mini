package queue

import (
	"encoding/binary"
	"hash/crc32"
	"strings"
	"unicode/utf8"
)

const (
	journalFree = iota
	journalWriting
	journalPrepared
	journalDestStaged
	journalCommitted
	journalSourceAcked
	journalAborted
	journalPublished
	journalAborting
)

const journalRecordSize = 328

type transferJournal struct {
	data []byte
}

type transferRecord struct {
	sourceDeliveryID      string
	targetProcessID       string
	targetGeneration      uint64
	targetSequence        uint64
	targetIndex           uint32
	targetPayloadLength   uint32
	targetPayloadChecksum uint32
	requestClientIndex    uint32
	requestRecordIndex    uint32
	requestSequence       uint64
	requestFingerprint    [32]byte
}

// find 查找与请求关联的转移日志记录。
// 参数：sourceDeliveryID 为要转移的来源投递标识。
// 返回：匹配的日志记录、首个空闲记录及扫描错误；未找到的记录返回 nil。
func (j *transferJournal) find(sourceDeliveryID string) (existing []byte, free []byte, err error) {
	for offset := 0; offset < len(j.data); offset += journalRecordSize {
		row := j.data[offset : offset+journalRecordSize]
		switch loadState(row) {
		case journalFree:
			if free == nil {
				free = row
			}
		case journalWriting:
			return nil, nil, queueError(CodeQueueRecoveryFailed, "unresolved Transfer Journal write")
		default:
			record, err := readTransferRecord(row)
			if err != nil {
				return nil, nil, err
			}
			if record.sourceDeliveryID == sourceDeliveryID {
				existing = row
			}
		}
	}
	return existing, free, nil
}

// writeTransferRecord 将转移记录写入日志。
// 参数：row 为当前持久记录的字节视图；record 为需要读取、写入或重放的记录。
func writeTransferRecord(row []byte, record transferRecord) {
	storeState(row, journalWriting)
	clear(row[4:])
	binary.LittleEndian.PutUint64(row[8:16], record.targetGeneration)
	binary.LittleEndian.PutUint64(row[16:24], record.targetSequence)
	binary.LittleEndian.PutUint32(row[24:28], record.targetIndex)
	binary.LittleEndian.PutUint32(row[28:32], record.targetPayloadLength)
	binary.LittleEndian.PutUint32(row[32:36], record.targetPayloadChecksum)
	binary.LittleEndian.PutUint32(row[36:40], uint32(len(record.sourceDeliveryID)))
	binary.LittleEndian.PutUint32(row[40:44], uint32(len(record.targetProcessID)))
	copy(row[48:144], record.sourceDeliveryID)
	copy(row[144:272], record.targetProcessID)
	binary.LittleEndian.PutUint32(row[272:276], record.requestClientIndex)
	binary.LittleEndian.PutUint32(row[276:280], record.requestRecordIndex)
	binary.LittleEndian.PutUint64(row[280:288], record.requestSequence)
	copy(row[288:320], record.requestFingerprint[:])
	binary.LittleEndian.PutUint32(row[4:8], crc32.Checksum(row[8:], controlChecksumTable))
	storeState(row, journalPrepared)
}

// readTransferRecord 读取转移日志记录。
// 参数：row 为当前持久记录的字节视图。
// 返回：transferRecord 值；操作失败原因，成功时为 nil。
func readTransferRecord(row []byte) (transferRecord, error) {
	state := loadState(row)
	sourceLen := binary.LittleEndian.Uint32(row[36:40])
	targetLen := binary.LittleEndian.Uint32(row[40:44])
	if state < journalPrepared || state > journalAborting || sourceLen == 0 || sourceLen > 96 ||
		targetLen == 0 || targetLen > 128 ||
		binary.LittleEndian.Uint32(row[4:8]) != crc32.Checksum(row[8:], controlChecksumTable) {
		return transferRecord{}, queueError(CodeQueueRecoveryFailed, "invalid Transfer Journal state, lengths or checksum")
	}
	record := transferRecord{
		sourceDeliveryID: string(row[48 : 48+sourceLen]), targetProcessID: string(row[144 : 144+targetLen]),
		targetGeneration: binary.LittleEndian.Uint64(row[8:16]), targetSequence: binary.LittleEndian.Uint64(row[16:24]),
		targetIndex: binary.LittleEndian.Uint32(row[24:28]), targetPayloadLength: binary.LittleEndian.Uint32(row[28:32]),
		targetPayloadChecksum: binary.LittleEndian.Uint32(row[32:36]),
		requestClientIndex:    binary.LittleEndian.Uint32(row[272:276]),
		requestRecordIndex:    binary.LittleEndian.Uint32(row[276:280]),
		requestSequence:       binary.LittleEndian.Uint64(row[280:288]),
		requestFingerprint:    [32]byte(row[288:320]),
	}
	if record.targetGeneration == 0 || record.targetSequence == 0 || record.targetPayloadLength == 0 ||
		!utf8.ValidString(record.targetProcessID) || strings.ContainsAny(record.targetProcessID, "/\x00") {
		return transferRecord{}, queueError(CodeQueueRecoveryFailed, "invalid Transfer Journal target")
	}
	return record, nil
}

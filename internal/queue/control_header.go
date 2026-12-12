package queue

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"

	"triggerEngine/internal/config"
)

const (
	controlMagic          = "PHERQCTL"
	controlABIVersion     = config.QueueABIVersion
	controlHeaderSize     = 120
	controlChecksumOffset = 112
)

var controlChecksumTable = crc32.MakeTable(crc32.Castagnoli)

type controlIdentity struct {
	bootID       [16]byte
	configDigest [32]byte
	layoutDigest [32]byte
}

// All fields occupy fixed offsets. The final four bytes are reserved and
// remain zero in ABI v2. No Go values are placed in mapped storage.
// writeControlHeader 把控制区元数据写到共享内存头。
// 参数：region 为该函数处理的字节数据；identity 为用于校验部署一致性的身份信息；generation 为用于区分队列实例复用的代际。
// 返回：操作失败原因，成功时为 nil。
func writeControlHeader(region []byte, identity controlIdentity, generation uint64) error {
	if len(region) < controlHeaderSize || generation == 0 {
		return queueError(CodeQueueRecoveryFailed, "invalid Control SHM size or generation")
	}
	header := region[:controlHeaderSize]
	clear(header)
	copy(header[:8], controlMagic)
	binary.LittleEndian.PutUint32(header[8:12], controlABIVersion)
	binary.LittleEndian.PutUint32(header[12:16], controlHeaderSize)
	binary.LittleEndian.PutUint64(header[16:24], uint64(len(region)))
	binary.LittleEndian.PutUint64(header[24:32], generation)
	copy(header[32:48], identity.bootID[:])
	copy(header[48:80], identity.configDigest[:])
	copy(header[80:112], identity.layoutDigest[:])
	binary.LittleEndian.PutUint32(header[112:116], crc32.Checksum(header[:controlChecksumOffset], controlChecksumTable))
	return nil
}

// readControlHeader 从共享内存控制头读取元数据。
// 参数：region 为该函数处理的字节数据；identity 为用于校验部署一致性的身份信息。
// 返回：该操作所述的数值；操作失败原因，成功时为 nil。
func readControlHeader(region []byte, identity controlIdentity) (uint64, error) {
	if len(region) < controlHeaderSize {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM header is truncated")
	}
	header := region[:controlHeaderSize]
	if string(header[:8]) != controlMagic ||
		binary.LittleEndian.Uint32(header[8:12]) != controlABIVersion ||
		binary.LittleEndian.Uint32(header[12:16]) != controlHeaderSize {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM magic, ABI or header size mismatch")
	}
	if binary.LittleEndian.Uint64(header[16:24]) != uint64(len(region)) ||
		binary.LittleEndian.Uint32(header[112:116]) != crc32.Checksum(header[:controlChecksumOffset], controlChecksumTable) ||
		binary.LittleEndian.Uint32(header[116:120]) != 0 {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM length or checksum mismatch")
	}
	if !bytes.Equal(header[32:48], identity.bootID[:]) || !bytes.Equal(header[48:80], identity.configDigest[:]) {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM boot ID or configuration digest mismatch")
	}
	if !bytes.Equal(header[80:112], identity.layoutDigest[:]) {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM Queue layout or storage policy mismatch")
	}
	generation := binary.LittleEndian.Uint64(header[24:32])
	if generation == 0 {
		return 0, queueError(CodeQueueRecoveryFailed, "Control SHM generation is zero")
	}
	return generation, nil
}

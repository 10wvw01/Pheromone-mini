package mocke2e

import "syscall"

// allocateBatch 分配用于测试批次的内存。
// 参数：size 为待申请、处理或比较的大小。
// 返回：该函数处理的字节数据；操作失败原因，成功时为 nil。
func allocateBatch(size int) ([]byte, error) {
	return syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
}

// releaseBatch 释放测试批次占用的内存。
// 参数：data 为当前解析或处理的输入数据。
// 返回：操作失败原因，成功时为 nil。
func releaseBatch(data []byte) error {
	return syscall.Munmap(data)
}

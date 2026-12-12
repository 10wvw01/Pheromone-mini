//go:build !unix

package shm

import "errors"

// NewShmPoolMmap 返回当前平台不支持匿名共享映射的错误。
// 参数：槽位和桶的布局配置。
// 返回：底层共享对象池；操作失败原因，成功时为 nil。
func NewShmPoolMmap(PoolConfig) (*ShmPool, error) {
	return nil, errors.New("shared mmap requires Unix")
}

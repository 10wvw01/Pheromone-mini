//go:build !unix

package shm

import "errors"

func NewShmPoolMmap(PoolConfig) (*ShmPool, error) {
	return nil, errors.New("shared mmap requires Unix")
}

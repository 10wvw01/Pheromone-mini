//go:build linux

package shmqueue

/*
#cgo CFLAGS: -D_POSIX_C_SOURCE=200809L
#cgo LDFLAGS: -lrt
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>

static int poc_shm_open(const char *name, int flags, unsigned int mode, int *err) {
    int fd = shm_open(name, flags, (mode_t)mode);
    if (fd < 0) *err = errno;
    return fd;
}
static int poc_ftruncate(int fd, long long size, int *err) {
    int rc = ftruncate(fd, (off_t)size);
    if (rc < 0) *err = errno;
    return rc;
}
static int poc_shm_unlink(const char *name, int *err) {
    int rc = shm_unlink(name);
    if (rc < 0) *err = errno;
    return rc;
}
*/
import "C"

import (
	"fmt"
	"syscall"
	"unsafe"
)

func posixSHMOpen(name string, flags int, mode uint32) (int, error) {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	var cErr C.int
	fd := C.poc_shm_open(cName, C.int(flags), C.uint(mode), &cErr)
	if fd < 0 {
		return -1, syscall.Errno(cErr)
	}
	return int(fd), nil
}

func posixFtruncate(fd int, size int64) error {
	var cErr C.int
	rc := C.poc_ftruncate(C.int(fd), C.longlong(size), &cErr)
	if rc < 0 {
		return syscall.Errno(cErr)
	}
	return nil
}

func posixSHMUnlink(name string) error {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	var cErr C.int
	rc := C.poc_shm_unlink(cName, &cErr)
	if rc < 0 {
		return fmt.Errorf("shm_unlink(%s): %w", name, syscall.Errno(cErr))
	}
	return nil
}

//go:build linux && cgo && perftrace_vdso

package perftrace

/*
#define _GNU_SOURCE
#include <errno.h>
#include <stdint.h>
#include <time.h>

static int pheromone_raw_clock(uint64_t *result) {
	struct timespec ts;
	if (clock_gettime(CLOCK_MONOTONIC_RAW, &ts) != 0) {
		return errno;
	}
	if (ts.tv_sec < 0 || ts.tv_nsec < 0 || ts.tv_nsec >= 1000000000L ||
	    (uint64_t)ts.tv_sec > (UINT64_MAX - (uint64_t)ts.tv_nsec) / 1000000000ULL) {
		return EOVERFLOW;
	}
	*result = (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
	return 0;
}
*/
import "C"

import "syscall"

// Optional experiment: libc may use the vDSO or fall back to a syscall.
// The CLOCK_MONOTONIC_RAW domain is unchanged. The default remains pure Go.
func rawNow() (uint64, error) {
	var ns C.uint64_t
	if code := C.pheromone_raw_clock(&ns); code != 0 {
		return 0, syscall.Errno(code)
	}
	return uint64(ns), nil
}

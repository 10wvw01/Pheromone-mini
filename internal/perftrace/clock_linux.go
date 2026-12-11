package perftrace

import "triggerEngine/internal/timing"

func rawNow() (uint64, error) { return timing.MonotonicRawNowNS() }

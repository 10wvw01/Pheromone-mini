package timing

func Now() int64 {
	n, e := MonotonicRawNowNS()
	if e != nil {
		panic(e)
	}
	return int64(n)
}

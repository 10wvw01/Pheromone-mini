package timing

import "os"

var enabled = os.Getenv("TRACE") != "off"

func Stamp() int64 {
	if enabled {
		return Now()
	}
	return 0
}

//go:build linux

package main

import "fmt"

func main() {
	fmt.Println("PoC 1 POSIX SHM queue: run `go test -count=1 -v ./...` to execute the multi-process validation suite.")
}

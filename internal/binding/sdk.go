// Package binding keeps SDK construction private to the framework.
package binding

import "context"

type Client interface {
	Put(context.Context, string, string, string, []byte) (string, error)
	Get(context.Context, string, string, string) ([]byte, error)
}

var New func(context.Context, Client, string, string) any

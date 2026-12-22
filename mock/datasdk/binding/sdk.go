// Package binding connects the framework client to the frozen taskapi type.
package binding

import "context"

type Client interface {
	Put(context.Context, string, string, string, []byte) (string, error)
	Get(context.Context, string, string, string) ([]byte, error)
}

type Factory func(context.Context, Client, string, string) any

var factory Factory

// Register is called once by taskapi during package initialization.
func Register(f Factory) {
	if f == nil || factory != nil {
		panic("invalid SDK factory registration")
	}
	factory = f
}

func New(ctx context.Context, client Client, app, pid string) any {
	return factory(ctx, client, app, pid)
}

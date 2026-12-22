package datasdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"triggerEngine/internal/platform/config"
	"triggerEngine/mock/datasdk/binding"
	"triggerEngine/mock/ipc"
	c "triggerEngine/pkg/contract"
	a "triggerEngine/pkg/taskapi"
)

type client struct{ config.Service }

func New(ctx context.Context, s config.Service, app, pid string) *a.DataSDK {
	return binding.New(ctx, client{s}, app, pid).(*a.DataSDK)
}
func (p client) call(ctx context.Context, f ipc.Frame, out any) error {
	ctx, cancel := context.WithTimeout(ctx, p.Service.SDK)
	defer cancel()
	err := ipc.Call(ctx, p.Service, p.Service.Pool, f, out)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return errors.New("OPERATION_TIMEOUT")
	}
	if errors.As(err, &ne) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("DATA_POOL_UNAVAILABLE %w", err)
	}
	return err
}
func (p client) Put(ctx context.Context, app, pid, typ string, b []byte) (string, error) {
	if len(b) > p.Object {
		return "", errors.New("INVALID_OBJECT")
	}
	id := c.ID()
	var out ipc.PutObjectResponse
	err := p.call(ctx, ipc.New("PUT_OBJECT", id, app, ipc.PutObjectRequest{RequestID: id, AppName: app, ObjectType: typ, SourcePID: &a.PID{ProcessID: pid}, Data: b}), &out)
	if !out.Committed || out.RequestID != id || out.ObjRef.Type != typ || out.ObjRef.ID == "" {
		if err == nil {
			err = errors.New("INVALID_RESPONSE")
		}
		return "", err
	}
	if !out.Notified && err == nil {
		err = errors.New("NOTIFY_ERROR")
	}
	return out.ObjRef.ID, err
}
func (p client) Get(ctx context.Context, app, id, typ string) ([]byte, error) {
	req := c.ID()
	var out ipc.GetObjectResponse
	err := p.call(ctx, ipc.New("GET_OBJECT", req, app, ipc.GetObjectRequest{RequestID: req, AppName: app, ObjRef: a.ObjRef{ID: id, Type: typ}}), &out)
	if err == nil && (out.RequestID != req || out.ObjectType != typ || len(out.Data) > p.Object) {
		return nil, errors.New("INVALID_RESPONSE")
	}
	return out.Data, err
}

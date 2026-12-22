package ipc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"triggerEngine/internal/binding"
	"triggerEngine/internal/platform/config"
	c "triggerEngine/pkg/contract"
	a "triggerEngine/pkg/taskapi"
)

type Pool struct{ config.Service }

func (p Pool) SDK(ctx context.Context, app, pid string) *a.DataSDK {
	return binding.New(ctx, p, app, pid).(*a.DataSDK)
}
func (p Pool) call(ctx context.Context, f Frame, out any) error {
	ctx, cancel := context.WithTimeout(ctx, p.Service.SDK)
	defer cancel()
	err := Call(ctx, p.Service, p.Service.Pool, f, out)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return errors.New("OPERATION_TIMEOUT")
	}
	if errors.As(err, &ne) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("DATA_POOL_UNAVAILABLE %w", err)
	}
	return err
}
func (p Pool) Put(ctx context.Context, app, pid, typ string, b []byte) (string, error) {
	if len(b) > p.Object {
		return "", errors.New("INVALID_OBJECT")
	}
	id := c.ID()
	var out PutObjectResponse
	err := p.call(ctx, New("PUT_OBJECT", id, app, PutObjectRequest{id, app, typ, &a.PID{ProcessID: pid}, b}), &out)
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
func (p Pool) Get(ctx context.Context, app, id, typ string) ([]byte, error) {
	req := c.ID()
	var out GetObjectResponse
	err := p.call(ctx, New("GET_OBJECT", req, app, GetObjectRequest{req, app, a.ObjRef{ID: id, Type: typ}}), &out)
	if err == nil && (out.RequestID != req || out.ObjectType != typ || len(out.Data) > p.Object) {
		return nil, errors.New("INVALID_RESPONSE")
	}
	return out.Data, err
}

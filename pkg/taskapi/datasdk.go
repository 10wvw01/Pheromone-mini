package taskapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"reflect"
	"time"
	"triggerEngine/mock/datasdk/binding"
)

type DataSDK struct {
	ctx      context.Context
	client   binding.Client
	app, pid string
}

func init() {
	binding.Register(func(ctx context.Context, c binding.Client, a, p string) any { return &DataSDK{ctx, c, a, p} })
}
func (e *NotifyError) Error() string { return fmt.Sprintf("NOTIFY_ERROR %s: %v", e.ObjRef.ID, e.Cause) }
func (e *NotifyError) Unwrap() error { return e.Cause }
func name(v any, ptr bool) string {
	t := reflect.TypeOf(v)
	if t == nil {
		return ""
	}
	if t.Kind() == reflect.Pointer {
		if reflect.ValueOf(v).IsNil() {
			return ""
		}
		t = t.Elem()
	} else if ptr {
		return ""
	}
	if t.Kind() != reflect.Struct {
		return ""
	}
	return t.Name()
}
func (s *DataSDK) check() error {
	if s == nil || s.ctx == nil || s.client == nil || s.app == "" || s.pid == "" {
		return errors.New("DATA_POOL_UNAVAILABLE")
	}
	return s.ctx.Err()
}
func (s *DataSDK) Put(obj any) (ObjRef, error) {
	start := time.Now()
	var zero ObjRef
	if e := s.check(); e != nil {
		return zero, e
	}
	typ := name(obj, false)
	if typ == "" {
		return zero, errors.New("INVALID_OBJECT")
	}
	b, e := json.Marshal(obj)
	if e != nil {
		return zero, fmt.Errorf("INVALID_OBJECT: %w", e)
	}
	id, e := s.client.Put(s.ctx, s.app, s.pid, typ, b)
	if id == "" {
		if e == nil {
			e = errors.New("INVALID_RESPONSE")
		}
		return zero, e
	}
	ref := ObjRef{id, typ}
	log.Printf("metric=put ns=%d ref=%s", time.Since(start), id)
	if e != nil {
		return ref, &NotifyError{ref, e}
	}
	return ref, nil
}
func (s *DataSDK) Get(ref *ObjRef, dst any) error {
	start := time.Now()
	if e := s.check(); e != nil {
		return e
	}
	if ref == nil || ref.ID == "" || ref.Type == "" {
		return errors.New("INVALID_OBJREF")
	}
	if name(dst, true) != ref.Type {
		return errors.New("OBJECT_TYPE_MISMATCH")
	}
	b, e := s.client.Get(s.ctx, s.app, ref.ID, ref.Type)
	if e != nil {
		return e
	}
	if e = json.Unmarshal(b, dst); e != nil {
		return fmt.Errorf("DECODE_ERROR: %w", e)
	}
	log.Printf("metric=get ns=%d ref=%s", time.Since(start), ref.ID)
	return nil
}

package main

import (
	"bytes"
	"errors"
	"log"
	b "triggerEngine/examples/v150/business"
	a "triggerEngine/pkg/taskapi"
)

func TaskA(t a.Task, s *a.DataSDK) error {
	var v b.SessionDataA
	if e := s.Get(t.Objs[0], &v); e != nil {
		return e
	}
	ref, e := b.Submit(s, &b.ResultDataB{SessionID: v.SessionID, Result: bytes.ToUpper(v.Payload)})
	var n *a.NotifyError
	if errors.As(e, &n) {
		log.Printf("notification unconfirmed ref=%s", ref.ID)
		return nil
	}
	return e
}
func NewResultNotify(ev a.Event, s *a.DataSDK) (any, error) {
	var v b.ResultDataB
	if e := s.Get(ev.Objs[0], &v); e != nil {
		return nil, e
	}
	return &b.ResultNotify{SessionID: v.SessionID}, nil
}

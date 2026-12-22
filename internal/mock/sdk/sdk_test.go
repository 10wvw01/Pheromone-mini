package sdk

import (
	"context"
	"errors"
	"testing"
	c "triggerEngine/pkg/contract"
)

type broken struct{}

var failure = errors.New("offline")

func (broken) Get(context.Context, string) ([]byte, error) { return nil, failure }
func (broken) Write(_ context.Context, m c.Message) (string, error) {
	if m.SessionID != "s" || m.Bucket != "b" || m.Key != "k" {
		panic("context lost")
	}
	return "committed", failure
}
func TestFailure(t *testing.T) {
	s := Session{broken{}, "s"}
	if ref, e := s.Put(t.Context(), "b", "k", []byte("x")); e != failure || ref != "committed" {
		t.Fatal(ref, e)
	}
	if _, e := s.Get(t.Context(), "missing"); e != failure {
		t.Fatal(e)
	}
}

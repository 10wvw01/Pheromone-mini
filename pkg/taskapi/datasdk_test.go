package taskapi

import (
	"reflect"
	"testing"
)

func TestFrozenABI(t *testing.T) {
	typ := reflect.TypeOf((*DataSDK)(nil))
	if typ.NumMethod() != 2 || typ.Method(0).Name != "Get" || typ.Method(1).Name != "Put" {
		t.Fatal(typ)
	}
	var _ func(*DataSDK, any) (ObjRef, error) = (*DataSDK).Put
	var _ func(*DataSDK, *ObjRef, any) error = (*DataSDK).Get
	for v, n := range map[reflect.Type]int{reflect.TypeOf(ObjRef{}): 2, reflect.TypeOf(PID{}): 1, reflect.TypeOf(Event{}): 5, reflect.TypeOf(Task{}): 4, reflect.TypeOf(Message{}): 3} {
		if v.NumField() != n {
			t.Fatal(v)
		}
	}
}

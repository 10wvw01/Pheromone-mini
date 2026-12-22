package taskapi_test

import (
	"reflect"
	"testing"
	"triggerEngine/pkg/taskapi"
)

func TestFrozenABI(t *testing.T) {
	typ := reflect.TypeOf((*taskapi.DataSDK)(nil))
	if typ.NumMethod() != 2 || typ.Method(0).Name != "Get" || typ.Method(1).Name != "Put" {
		t.Fatal(typ)
	}
	var _ func(*taskapi.DataSDK, any) (taskapi.ObjRef, error) = (*taskapi.DataSDK).Put
	var _ func(*taskapi.DataSDK, *taskapi.ObjRef, any) error = (*taskapi.DataSDK).Get
	for v, n := range map[reflect.Type]int{reflect.TypeOf(taskapi.ObjRef{}): 2, reflect.TypeOf(taskapi.PID{}): 1, reflect.TypeOf(taskapi.Event{}): 5, reflect.TypeOf(taskapi.Task{}): 4, reflect.TypeOf(taskapi.Message{}): 3} {
		if v.NumField() != n {
			t.Fatal(v)
		}
	}
}

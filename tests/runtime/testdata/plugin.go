package main

import (
	"errors"
	a "triggerEngine/pkg/taskapi"
)

func Pass(a.Task, *a.DataSDK) error  { return nil }
func Fail(a.Task, *a.DataSDK) error  { return errors.New("test") }
func Crash(a.Task, *a.DataSDK) error { panic("test") }
func Invalid()                       {}

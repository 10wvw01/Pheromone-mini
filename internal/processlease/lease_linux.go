//go:build linux

// Package processlease provides crash-released instance ownership evidence.
// Files are never unlinked while the namespace is active.
package processlease

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"triggerEngine/internal/nodeconfig"
)

func Managed(instance string) bool {
	if len(instance) != 32 {
		return false
	}
	b, err := hex.DecodeString(instance)
	return err == nil && hex.EncodeToString(b) == instance
}

func path(c nodeconfig.Config, instance string) string {
	return filepath.Join(c.RunDir, c.Namespace+"-instance-"+instance+".lock")
}

func Hold(c nodeconfig.Config, instance string) (*os.File, error) {
	if !Managed(instance) {
		return nil, errors.New("invalid process instance ID")
	}
	f, err := os.OpenFile(path(c, instance), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// State distinguishes an absent proof from a known exited owner. A held
// lock survives Node restarts. No PID reuse or wall-clock guess is involved.
func State(c nodeconfig.Config, instance string) (known, held bool, err error) {
	if !Managed(instance) {
		return false, false, nil
	}
	f, err := os.OpenFile(path(c, instance), os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	defer f.Close()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return true, true, nil
	}
	if err != nil {
		return false, false, err
	}
	return true, false, nil
}

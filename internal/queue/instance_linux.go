package queue

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"triggerEngine/internal/config"
)

type queueInstance struct {
	lock    *os.File
	control *sharedMemory
}

func loadQueueDeployment(path string) (config.QueueProcessConfig, controlIdentity, error) {
	queueConfig, err := config.LoadQueueProcessConfig(path)
	if err != nil {
		return config.QueueProcessConfig{}, controlIdentity{}, err
	}
	nodePath := os.Getenv("PHEROMONE_NODE_CONFIG")
	if nodePath == "" {
		return config.QueueProcessConfig{}, controlIdentity{}, errors.New("PHEROMONE_NODE_CONFIG must identify the deployment manifest")
	}
	nodeConfig, err := config.LoadNodeSchedulerConfig(nodePath)
	if err != nil {
		return config.QueueProcessConfig{}, controlIdentity{}, err
	}
	if err := config.ValidateNodeQueueConfig(nodeConfig, queueConfig); err != nil {
		return config.QueueProcessConfig{}, controlIdentity{}, err
	}
	digest, err := config.AppConfigDigest(nodeConfig.AppConfigPaths)
	if err != nil {
		return config.QueueProcessConfig{}, controlIdentity{}, err
	}

	bootID, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return config.QueueProcessConfig{}, controlIdentity{}, fmt.Errorf("read Linux boot ID: %w", err)
	}
	var identity controlIdentity
	bootBytes, err := hex.DecodeString(strings.ReplaceAll(strings.TrimSpace(string(bootID)), "-", ""))
	if err != nil || len(bootBytes) != len(identity.bootID) {
		return config.QueueProcessConfig{}, controlIdentity{}, errors.New("invalid Linux boot ID")
	}
	copy(identity.bootID[:], bootBytes)
	digestBytes, err := hex.DecodeString(digest)
	if err != nil || len(digestBytes) != len(identity.configDigest) {
		return config.QueueProcessConfig{}, controlIdentity{}, errors.New("invalid deployment configuration digest")
	}
	copy(identity.configDigest[:], digestBytes)
	return queueConfig, identity, nil
}

func openQueueInstance(cfg config.QueueInstanceConfig, identity controlIdentity, controlSize int) (*queueInstance, error) {
	if controlSize < controlHeaderSize || controlSize%8 != 0 || cfg.ABIVersion != controlABIVersion {
		return nil, queueError(CodeQueueRecoveryFailed, "invalid Control SHM size or ABI")
	}
	lock, err := acquireInstanceLock(cfg.LockPath)
	if err != nil {
		return nil, err
	}
	name := cfg.ControlSHMName
	control, err := mapSharedMemory(name, controlSize, false)
	switch {
	case errors.Is(err, os.ErrNotExist):
		control, err = mapSharedMemory(name, controlSize, true)
		if err == nil {
			err = writeControlHeader(control.data, identity, 1)
		}
	case err == nil:
		_, err = readControlHeader(control.data, identity)
	}
	if err != nil {
		if control != nil {
			err = errors.Join(err, control.close())
		}
		err = errors.Join(err, lock.Close())
		return nil, queueError(CodeQueueRecoveryFailed, "Control SHM %s: %v", name, err)
	}
	return &queueInstance{lock: lock, control: control}, nil
}

func (i *queueInstance) close() error {
	if i.lock == nil {
		return nil
	}
	if err := i.control.close(); err != nil {
		return err
	}
	err := i.lock.Close()
	i.lock = nil
	return err
}

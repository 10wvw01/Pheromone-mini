package main

import (
	"fmt"
	"slices"

	"triggerEngine/api"
)

// initialize 是上游接入入口，通过公共 API 逐份注册 App。
// 参数：paths 为待处理的路径列表。
// 返回：操作失败原因，成功时为 nil。
func initialize(paths ...string) error {
	// 一份配置注册一个 App；全部成功后才能发送业务通知。
	for _, path := range paths {
		if err := api.TriggerInit(path); err != nil {
			return fmt.Errorf("initialize %s: %w", path, err)
		}
		fmt.Println("init", path)
	}
	return nil
}

const session = "session-001"

type batch struct {
	values []int
}

type batchKey struct {
	app, bucket, key string
}

type committedBatch struct {
	session string
	batch   *batch
	addr    string
}

// demoSDK 用不透明字符串模拟 Data SDK 的跨进程地址 token。
// 真实 Data SDK 将负责 token 编码、解析、寻址和数据生命周期。
type demoSDK struct {
	records map[batchKey]committedBatch
	objects map[string]*batch
	next    uint64
}

// newDemoSDK 创建示例对象和批次索引。
// 返回：指向 demoSDK 的引用。
func newDemoSDK() *demoSDK {
	return &demoSDK{records: make(map[batchKey]committedBatch), objects: make(map[string]*batch)}
}

// commit 存入一批示例数据并触发通知。
// 参数：key 为用于匹配或索引数据的键；sessionID 为将同一批处理的输入输出相关联的会话标识；values 为一组 int；source 为来源对象或生产者。
// 返回：操作失败原因，成功时为 nil。
func (s *demoSDK) commit(key batchKey, sessionID string, values []int, source api.FunctionIdentity) error {
	if _, exists := s.records[key]; exists {
		return fmt.Errorf("batch already committed: %+v", key)
	}
	// 先发布完整批次，再通知。复制切片以保证调用方后续修改不会影响已提交数据。
	data := &batch{values: slices.Clone(values)}
	s.next++
	addr := fmt.Sprintf("mock://datasdk/batch-%08d", s.next)
	s.objects[addr] = data
	s.records[key] = committedBatch{session: sessionID, batch: data, addr: addr}
	event := api.DataReadyEvent{
		AppName: key.app, Bucket: key.bucket, Key: key.key,
		SessionID: sessionID, DataAddr: addr,
	}
	if err := api.EventTriggerNotify(event, source); err != nil {
		return fmt.Errorf("notify %+v: %w", key, err)
	}
	return nil
}

// readObject 按对象地址读取已提交批次。
// 参数：addr 为用于定位对象或服务的地址。
// 返回：指向 batch 的引用；操作失败原因，成功时为 nil。
func (s *demoSDK) readObject(addr string) (*batch, error) {
	data, ok := s.objects[addr]
	if !ok {
		return nil, fmt.Errorf("unknown mock DataAddr token: %q", addr)
	}
	return data, nil
}

// read 按批次键和会话标识读取整数数据。
// 参数：key 为用于匹配或索引数据的键；sessionID 为将同一批处理的输入输出相关联的会话标识。
// 返回：一组 int；操作失败原因，成功时为 nil。
func (s *demoSDK) read(key batchKey, sessionID string) ([]int, error) {
	record, ok := s.records[key]
	if !ok || record.session != sessionID {
		return nil, fmt.Errorf("batch not found for session %s: %+v", sessionID, key)
	}
	// 跨 App 读取发生在业务函数与 SDK 之间。返回副本以保护原批次。
	return slices.Clone(record.batch.values), nil
}

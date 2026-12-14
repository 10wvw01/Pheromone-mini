package shm

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync/atomic"

	"triggerEngine/api"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/perftrace"
)

type ObjRef struct {
	Slot, Gen   uint32
	Key         uint64
	Len, Bucket uint32
}

// String 将对象引用编码为字符串令牌。
// 返回：可用于稍后查找同一对象的编码令牌。
func (r ObjRef) String() string {
	var b [24]byte
	binary.LittleEndian.PutUint32(b[0:4], r.Slot)
	binary.LittleEndian.PutUint32(b[4:8], r.Gen)
	binary.LittleEndian.PutUint64(b[8:16], r.Key)
	binary.LittleEndian.PutUint32(b[16:20], r.Len)
	binary.LittleEndian.PutUint32(b[20:24], r.Bucket)
	return "shm://v1/" + hex.EncodeToString(b[:])
}

// ParseObjRef 把字符串令牌解码为对象引用。
// 参数：token 为调用方保存的不透明对象令牌。
// 返回：解出的槽位、代际、对象键、长度和桶及解析错误。
func ParseObjRef(token string) (ObjRef, error) {
	s, ok := strings.CutPrefix(token, "shm://v1/")
	if !ok || len(s) != 48 {
		return ObjRef{}, fmt.Errorf("invalid SHM ObjRef")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return ObjRef{}, err
	}
	return ObjRef{binary.LittleEndian.Uint32(b[:4]), binary.LittleEndian.Uint32(b[4:8]), binary.LittleEndian.Uint64(b[8:16]), binary.LittleEndian.Uint32(b[16:20]), binary.LittleEndian.Uint32(b[20:24])}, nil
}

// PutOptions 描述对象提交后的发布方式。Bucket 和 Key 是应用触发键，
// 与 Put 根据物理对象键选择的共享内存桶相互独立。
type PutOptions struct {
	AppName   string
	Bucket    string
	Key       string
	SessionID string
	Source    api.FunctionIdentity // 外部输入使用零值。
	StoreOnly bool                 // 只进入共享内存桶环，不发送就绪通知。
	Trace     *PutTrace
}

// PutTrace 保存可选的验收跟踪信息，由 SDK 在实际提交和通知边界记录。
type PutTrace struct {
	Logger          *slog.Logger
	LogPrefix       string
	LogAttrs        []any
	ProducerTaskID  string
	FinalOutput     bool // 末端产出使用数据提交阶段名，仍发送就绪通知。
	Publisher       *perftrace.PublisherTracker
	InjectedDelayNS uint64
}

// NotifyError 表示对象已经提交，触发运行时返回了通知错误。
type NotifyError struct {
	Err error
}

// Error 返回包含提交状态的诊断信息。
func (e *NotifyError) Error() string { return "object committed, notify failed: " + e.Err.Error() }

// Unwrap 返回触发运行时的原始错误，供 errors.Is 和 errors.As 检查。
func (e *NotifyError) Unwrap() error { return e.Err }

type DataSdk struct {
	pool *ShmPool
}

// NewDataSdk 构造绑定到共享池的数据 SDK。
// 参数：pool 为底层共享对象池。
// 返回：用于读写共享对象的 SDK。
func NewDataSdk(pool *ShmPool) *DataSdk { return &DataSdk{pool: pool} }

// RouteBucket 将对象键映射到路由桶。
// 参数：key 为用于匹配或索引数据的键。
// 返回：桶索引，范围为零至桶数量减一。
func (s *DataSdk) RouteBucket(key uint64) uint32 {
	return uint32((key * 0x9E3779B97F4A7C15 >> 48) % uint64(s.pool.cfg.BucketCount))
}

// Stats 获取底层共享池统计。
// 返回：共享池的统计快照。
func (s *DataSdk) Stats() PoolStats { return s.pool.Stats() }

// Put 将 bytes 写入 key 对应的共享对象，并按 opts 选择桶环或就绪通知投递。
// 写入失败返回零引用。通知失败返回已提交的引用和 NotifyError，
// 对象保持可读，因为部分下游任务可能已受理。
func (s *DataSdk) Put(key uint64, bytes []byte, opts PutOptions) (ObjRef, error) {
	var start uint64
	var operation *perftrace.PublisherOperation
	if opts.Trace != nil {
		if opts.Trace.Publisher != nil {
			operation = opts.Trace.Publisher.Begin(opts.Bucket, opts.SessionID, opts.Trace.InjectedDelayNS)
		}
		start = perftrace.Now()
		if operation != nil {
			operation.SetStart(start)
		}
	}
	bucket := s.RouteBucket(key)
	idx, ok := s.pool.Alloc()
	if !ok {
		return ObjRef{}, ErrPoolFull
	}
	if err := s.pool.Write(idx, key, bucket, bytes); err != nil {
		s.rollback(idx)
		return ObjRef{}, err
	}
	_, gen, _, _, _ := s.pool.SlotState(idx)
	ref := ObjRef{Slot: idx, Gen: gen, Key: key, Len: uint32(len(bytes)), Bucket: bucket}

	if opts.StoreOnly {
		if err := s.pool.PushBucket(bucket, idx); err != nil {
			s.rollback(idx)
			return ObjRef{}, err
		}
		return ref, nil
	}

	// 通知携带精确的对象引用，直接发布槽位即可。绕过物理桶环可避免
	// 并发生产者竞争同一桶时弹出其他写入的条目，也避免留下重复投递入口。
	if _, err := s.pool.publishSlot(bucket, idx); err != nil {
		s.rollback(idx)
		return ObjRef{}, err
	}
	if err := notifyReady(ref, opts, start, operation); err != nil {
		return ref, &NotifyError{Err: err}
	}
	return ref, nil
}

// notifyReady 将 ref 和 opts 组成就绪事件。start 是本次 Put 的跟踪起点，
// 通知失败时返回触发运行时的原始错误。
func notifyReady(ref ObjRef, opts PutOptions, start uint64, operation *perftrace.PublisherOperation) error {
	trace := opts.Trace
	var committed uint64
	if trace != nil {
		committed = perftrace.Now()
	}
	event := api.DataReadyEvent{
		AppName: opts.AppName, Bucket: opts.Bucket, Key: opts.Key,
		SessionID: opts.SessionID, DataAddr: ref.String(),
	}
	var log *slog.Logger
	if trace != nil {
		record := perftrace.Event(event)
		record.Producer = trace.ProducerTaskID
		if operation != nil {
			record.PublisherContext = operation.Evidence()
		}
		if trace.ProducerTaskID != "" {
			output := perftrace.Record{TaskID: trace.ProducerTaskID, App: opts.Source.AppName,
				Session: opts.SessionID, Data: event.DataAddr, Func: opts.Source.FuncName, SO: opts.Source.SOName}
			perftrace.Save(committed, "T25", output)
		}
		if trace.FinalOutput {
			perftrace.SaveBatch(record, perftrace.Stamp{At: start, Stage: "data_sdk.put_start"},
				perftrace.Stamp{At: committed, Stage: "data_sdk.committed"})
		} else {
			perftrace.SaveBatch(record, perftrace.Stamp{At: start, Stage: "T01"},
				perftrace.Stamp{At: committed, Stage: "T02"})
		}
		if trace.Logger != nil && trace.Logger.Enabled(context.Background(), slog.LevelDebug) {
			log = trace.Logger.With("session_id", opts.SessionID, "producer_task_id", trace.ProducerTaskID,
				"producer_func", opts.Source.FuncName, "bucket", opts.Bucket, "key", opts.Key, "data_addr", event.DataAddr)
			ipc.Trace(log, trace.LogPrefix+"data committed", trace.LogAttrs...)
			ipc.Trace(log, trace.LogPrefix+"EventTriggerNotify entered")
		}
	}
	var err error
	if operation != nil {
		err = api.EventTriggerNotifyWithPublisherContext(event, opts.Source, operation)
	} else {
		err = api.EventTriggerNotify(event, opts.Source)
	}
	if log != nil && err == nil {
		ipc.Trace(log, trace.LogPrefix+"EventTriggerNotify returned")
	}
	return err
}

// rollback 撤销未完成的写入并归还槽位。
// 参数：idx 为槽位索引。
func (s *DataSdk) rollback(idx uint32) {
	// A racing Pin can hold the guard briefly before discovering a stale
	// reference. The unpublished slot remains owned by Put until it is freed.
	for {
		err := s.pool.release(idx, nil, false)
		if err == nil {
			return
		}
		if err != ErrBusy {
			panic(err)
		}
		runtime.Gosched()
	}
}

// checked 校验引用并返回对应槽位视图。
// 参数：r 为共享对象引用，含槽位索引和代际。
// 返回：校验通过后的槽位字节视图及过期引用等错误。
func (s *DataSdk) checked(r *ObjRef) ([]byte, error) {
	if r == nil {
		return nil, ErrStaleRef
	}
	slot, ok := s.pool.slot(r.Slot)
	if !ok {
		return nil, BadIndexError{r.Slot}
	}
	return slot, s.pool.checkSlot(slot, r)
}

// checkSlot 核对槽位状态和对象引用身份。
// 参数：slot 为当前槽位的字节视图；r 为共享对象引用，含槽位索引和代际。
// 返回：操作失败原因，成功时为 nil。
func (p *ShmPool) checkSlot(slot []byte, r *ObjRef) error {
	if load32(slot, 4) != r.Gen {
		return ErrStaleRef
	}
	state := load32(slot, 0)
	if state != Queued && state != Consumed {
		return BadStateError{Queued, state}
	}
	if load64(slot, 8) != r.Key || load32(slot, 16) != r.Bucket || load32(slot, 20) != r.Len ||
		r.Len > p.cfg.SlotSize || load32(slot, 4) != r.Gen {
		return ErrStaleRef
	}
	return nil
}

// Get returns a borrowed zero-copy view; the caller must retain ownership or
// Pin/Unpin while using it. Never keep a slice after releasing its slot.
// Get 读取指定对象的内容。
// 参数：r 为共享对象引用，含槽位索引和代际。
// 返回：共享对象的借用切片及引用校验错误；有效期由对象所有权或保留计数保证。
func (s *DataSdk) Get(r *ObjRef) ([]byte, error) {
	slot, err := s.checked(r)
	if err != nil {
		return nil, err
	}
	end := slotHeader + int(r.Len)
	return slot[slotHeader:end:end], nil
}

// Pin and Unpin are the explicit task-lifetime extension to the M03 API.
// Pin 增加对象引用的保留计数。
// 参数：r 为共享对象引用，含槽位索引和代际。
// 返回：操作失败原因，成功时为 nil。
func (s *DataSdk) Pin(r *ObjRef) error {
	slot, err := s.checked(r)
	if err != nil {
		return err
	}
	for {
		n := load32(slot, 24)
		if n >= exclusive-1 {
			return ErrBusy
		}
		// 用 CAS 增加保留计数；成功后重新验证引用，覆盖竞争期间槽位复用的情况。
		if atomic.CompareAndSwapUint32(u32(slot, 24), n, n+1) {
			break
		}
	}
	if _, err := s.checked(r); err != nil {
		atomic.AddUint32(u32(slot, 24), ^uint32(0))
		return err
	}
	return nil
}

// Unpin 释放一次对象引用的保留。
// 参数：r 为共享对象引用，含槽位索引和代际。
func (s *DataSdk) Unpin(r *ObjRef) {
	if r == nil {
		return
	}
	slot, ok := s.pool.slot(r.Slot)
	if !ok || load32(slot, 4) != r.Gen {
		return
	}
	for {
		n := load32(slot, 24)
		if n == 0 || n >= exclusive {
			return
		}
		if atomic.CompareAndSwapUint32(u32(slot, 24), n, n-1) {
			return
		}
	}
}

// Set 更新已存在对象的内容。
// 参数：r 为共享对象引用，含槽位索引和代际；bytes 为待写入的对象字节。
// 返回：操作失败原因，成功时为 nil。
func (s *DataSdk) Set(r *ObjRef, bytes []byte) error {
	slot, err := s.checked(r)
	if err != nil {
		return err
	}
	if uint64(len(bytes)) > uint64(s.pool.cfg.SlotSize) {
		return TooLargeError{uint32(len(bytes)), s.pool.cfg.SlotSize}
	}
	// 通过同一字段取得排他写权限，存在保留计数时立即返回 ErrBusy。
	if !atomic.CompareAndSwapUint32(u32(slot, 24), 0, exclusive) {
		return ErrBusy
	}
	defer store32(slot, 24, 0)
	if _, err := s.checked(r); err != nil {
		return err
	}
	if state := load32(slot, 0); state != Queued {
		return BadStateError{Queued, state}
	}
	copy(slot[slotHeader:], bytes)
	r.Len = uint32(len(bytes))
	store32(slot, 20, r.Len)
	add64(s.pool.data, 88, uint64(len(bytes)))
	return nil
}

// Delete 按对象引用删除并回收槽位。
// 参数：r 为共享对象引用，含槽位索引和代际。
// 返回：操作失败原因，成功时为 nil。
func (s *DataSdk) Delete(r *ObjRef) error {
	if r == nil {
		return ErrStaleRef
	}
	return s.pool.release(r.Slot, r, false)
}

// MarkConsumed 按引用标记对象已消费。
// 参数：r 为共享对象引用，含槽位索引和代际。
func (s *DataSdk) MarkConsumed(r *ObjRef) {
	_ = s.Consume(r)
}

// Consume is the error-returning form used by the harness for strict checks.
// Consume 按引用将对象标记已消费并回收。
// 参数：r 为共享对象引用，含槽位索引和代际。
// 返回：操作失败原因，成功时为 nil。
func (s *DataSdk) Consume(r *ObjRef) error {
	if r == nil {
		return ErrStaleRef
	}
	return s.pool.release(r.Slot, r, true)
}

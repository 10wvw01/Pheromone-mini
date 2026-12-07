package mockpools

import (
 "errors"
 "fmt"
 "sort"
 "sync"
)

var ErrNoCapacity = errors.New("no immediately available worker")
var ErrPoolClosed = errors.New("pool closed")

type Pool struct {
 mu sync.Mutex
 idle int
 closed bool
 jobs chan func()
 wg sync.WaitGroup
}

func NewPool(workers int) *Pool {
 if workers <= 0 { panic("workers must be positive") }
 p := &Pool{idle: workers, jobs: make(chan func(), workers)}
 for i:=0;i<workers;i++ { p.wg.Add(1); go func(){ defer p.wg.Done(); for job := range p.jobs { func(){ defer func(){ p.mu.Lock(); p.idle++; p.mu.Unlock() }(); job() }() } }() }
 return p
}
func (p *Pool) IdleWorkers() (int,error) {
 p.mu.Lock(); defer p.mu.Unlock()
 if p.closed { return 0,ErrPoolClosed }; return p.idle,nil
}
func (p *Pool) TryEnqueue(job func()) error {
 if job==nil { return errors.New("nil job") }
 p.mu.Lock(); defer p.mu.Unlock()
 if p.closed { return ErrPoolClosed }
 if p.idle==0 { return ErrNoCapacity }
 p.idle--
 p.jobs<-job
 return nil
}
func (p *Pool) Close() { p.mu.Lock(); if !p.closed {p.closed=true;close(p.jobs)};p.mu.Unlock();p.wg.Wait() }

type Candidate interface { IdleWorkers()(int,error); TryEnqueue(func()) error }
type PoolSet [4]Candidate

// TryEnqueue takes an advisory snapshot, then atomically reserves a worker.
func (s PoolSet) TryEnqueue(job func()) (int,error) {
 type item struct { id,idle int }; var items []item; var faults []error
 for i,p:=range s { if p==nil {faults=append(faults,fmt.Errorf("pool %d missing",i));continue}; n,err:=p.IdleWorkers();if err!=nil {faults=append(faults,fmt.Errorf("pool %d query: %w",i,err));continue};if n>0 {items=append(items,item{i,n})} }
 sort.SliceStable(items,func(i,j int)bool{return items[i].idle>items[j].idle})
 for _,it:=range items {err:=s[it.id].TryEnqueue(job);if err==nil{return it.id,nil};if !errors.Is(err,ErrNoCapacity){faults=append(faults,fmt.Errorf("pool %d enqueue: %w",it.id,err))}}
 if len(faults)>0{return -1,errors.Join(faults...)};return -1,ErrNoCapacity
}

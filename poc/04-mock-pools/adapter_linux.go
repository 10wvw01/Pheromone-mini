//go:build linux

package mockpools

import (
 "errors"
 "fmt"

 shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
 journal "github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack"
)

// Execution is supplied by the mock application, not by the scheduler.
type Execution func(journal.Task) error

type Submission struct {
 PoolID int
 Done <-chan error
}

type admission struct {
 pools PoolSet
 j *journal.Journal
 process string
 execute Execution
 gate chan bool
 done chan error
 selected int
 enqueued bool
}

func newAdmission(pools PoolSet,j *journal.Journal,process string,execute Execution)*admission{
 return &admission{pools:pools,j:j,process:process,execute:execute,gate:make(chan bool,1),done:make(chan error,1),selected:-1}
}

// The mock execution wrapper waits for journal admission to commit before
// reporting Started. This closes the race between TryEnqueue and a fast worker.
func(a *admission)TryEnqueue(task journal.Task)error{
 if a.execute==nil{return errors.New("nil execution")}
 rec,err:=a.j.Get(task.TaskID);if err!=nil{return fmt.Errorf("journal required: %w",err)}
 if rec.Task!=task{return journal.ErrTaskIDConflict}
 id,err:=a.pools.TryEnqueue(func(){
  defer close(a.done)
  if !<-a.gate {a.done<-errors.New("admission not committed");return}
  if _,err:=journal.WorkerStarted(a.j,task.TaskID,a.process);err!=nil{a.done<-err;return}
  if err:=a.execute(task);err!=nil {
   _,updateErr:=journal.WorkerFailed(a.j,task.TaskID,err)
   a.done<-errors.Join(err,updateErr);return
  }
  _,err:=journal.WorkerCompleted(a.j,task.TaskID);a.done<-err
 })
 if err==nil{a.selected=id;a.enqueued=true};return err
}
func(a *admission)finish(accepted bool) Submission{
 if !a.enqueued{return Submission{PoolID:-1}}
 a.gate<-accepted
 return Submission{PoolID:a.selected,Done:a.done}
}

func DispatchLocal(pools PoolSet,j *journal.Journal,task journal.Task,process string,execute Execution)(journal.Record,Submission,error){
 a:=newAdmission(pools,j,process,execute)
 rec,err:=journal.DispatchLocal(j,task,process,a)
 sub:=a.finish(err==nil && rec.State==journal.LocalAccepted && rec.TargetProcessInstanceID==process)
 return rec,sub,err
}

func HandleOutput(pools PoolSet,j *journal.Journal,q *shmqueue.Queue,lease shmqueue.MessageLease,token shmqueue.LeaseToken,process string,execute Execution)(journal.AdmissionResult,Submission,error){
 a:=newAdmission(pools,j,process,execute)
 result,err:=journal.HandleOutputLease(j,q,lease,token,process,a)
 // If queue ACK fails after a committed ACCEPTED, execution still belongs
 // to this process. The redelivery path uses the Journal to skip duplicate admission.
 sub:=a.finish(result.Accepted && !result.Duplicate)
 return result,sub,err
}

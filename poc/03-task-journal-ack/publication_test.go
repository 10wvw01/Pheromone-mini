//go:build linux

package taskjournal

import (
 "testing"
 "time"

 shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

// Model the real multi-process publication window deterministically: the
// watcher consumes the record before the publisher updates its queued state.
func TestWatcherMayAdvanceBeforePublisherUpdatesJournal(t *testing.T) {
 j,_:=newTestJournal(t,8)
 in,_:=newTestQueue(t,"poc3_pub_in",8)
 out,_:=newTestQueue(t,"poc3_pub_out",8)
 task:=testTask("publication-race")
 if _,_,err:=j.Create(task);err!=nil{t.Fatal(err)}
 payload,err:=EncodeTask(task);if err!=nil{t.Fatal(err)}
 if err=in.Write(payload,time.Second);err!=nil{t.Fatal(err)}
 token,_:=shmqueue.NewLeaseToken();lease,err:=in.Lease(token,time.Second);if err!=nil{t.Fatal(err)}
 if _,err=HandleInputLease(j,in,lease,token);err!=nil{t.Fatal(err)}
 r,err:=finishPublication(j,task.TaskID,Created,InputQueued,0,"")
 if err!=nil||r.State!=NodePending{t.Fatalf("input reconciliation: %+v %v",r,err)}
 r,err=j.Transition(task.TaskID,NodePending,OutputPending,func(r *Record){r.TargetProcessInstanceID="p2";r.DeliveryAttempt++})
 if err!=nil{t.Fatal(err)}
 if err=out.Write(payload,time.Second);err!=nil{t.Fatal(err)}
 token,_=shmqueue.NewLeaseToken();lease,err=out.Lease(token,time.Second);if err!=nil{t.Fatal(err)}
 result,err:=HandleOutputLease(j,out,lease,token,"p2",PoolFunc(func(Task)error{return nil}))
 if err!=nil||!result.Accepted{t.Fatalf("admission: %+v %v",result,err)}
 r,err=finishPublication(j,task.TaskID,OutputPending,OutputQueued,r.DeliveryAttempt,"p2")
 if err!=nil||r.State!=Accepted{t.Fatalf("output reconciliation: %+v %v",r,err)}
}

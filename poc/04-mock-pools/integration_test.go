//go:build linux

package mockpools

import(
 "errors"
 "fmt"
 "os"
 "testing"
 "time"

 shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
 journal "github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack"
)
func newJournal(t *testing.T,capacity uint32)*journal.Journal{
 t.Helper();name:=fmt.Sprintf("/poc4_j_%d_%d",os.Getpid(),time.Now().UnixNano());j,e:=journal.OpenOrCreate(name,capacity);if e!=nil{t.Fatal(e)};t.Cleanup(func(){if e:=j.Close();e!=nil{t.Error(e)};if e:=j.Unlink();e!=nil{t.Error(e)}});return j
}
func newQueue(t *testing.T,prefix string)*shmqueue.Queue{
 t.Helper();name:=fmt.Sprintf("/poc4_%s_%d_%d",prefix,os.Getpid(),time.Now().UnixNano());q,e:=shmqueue.CreateQueue(name,8,1024);if e!=nil{t.Fatal(e)};t.Cleanup(func(){if e:=q.Close();e!=nil{t.Error(e)};if e:=shmqueue.UnlinkQueue(name);e!=nil{t.Error(e)}});return q
}
func task(id string)journal.Task{return journal.Task{TaskID:id,SourceProcessInstanceID:"p1",FuncName:"b",SOName:"b.so",DataRef:"mock-address"}}
func await(t *testing.T,sub Submission)error{t.Helper();if sub.Done==nil{t.Fatal("missing worker")};select{case e:=<-sub.Done:return e;case <-time.After(3*time.Second):t.Fatal("worker timeout");return nil}}
func TestJournalLifecycleWithActualMockWorker(t *testing.T){
 j:=newJournal(t,8);s,_:=makeSet(t);businessErr:=errors.New("mock execution failure")
 for i,fail:=range []bool{false,true}{x:=task(fmt.Sprintf("life-%d",i));_,sub,e:=DispatchLocal(s,j,x,"p1",func(got journal.Task)error{r,e:=j.Get(got.TaskID);if e!=nil{return e};if r.State!=journal.Running||r.Task!=got{return fmt.Errorf("unexpected worker state: %+v",r)};if fail{return businessErr};return nil});if e!=nil{t.Fatal(e)};e=await(t,sub);if fail&&!errors.Is(e,businessErr)||!fail&&e!=nil{t.Fatal(e)};r,e:=j.Get(x.TaskID);if e!=nil{t.Fatal(e)};want:=journal.Completed;if fail{want=journal.Failed};if r.State!=want||r.ExecutionAttempt!=1||r.TargetProcessInstanceID!="p1"{t.Fatalf("%+v",r)}}
}
func TestJournalFullPreventsEnqueue(t *testing.T){
 j:=newJournal(t,1);s,p:=makeSet(t);if _,_,e:=j.Create(task("existing"));e!=nil{t.Fatal(e)};_,sub,e:=DispatchLocal(s,j,task("overflow"),"p1",func(journal.Task)error{t.Error("must not execute");return nil});if !errors.Is(e,journal.ErrJournalFull)||sub.Done!=nil{t.Fatalf("sub=%+v err=%v",sub,e)};for _,pool:=range p{n,_:=pool.IdleWorkers();if n!=1{t.Fatal("worker reserved despite journal failure")}}
}
func TestFourBusyPoolsFallbackAndRemoteAdmission(t *testing.T){
 j:=newJournal(t,16);input:=newQueue(t,"in");output:=newQueue(t,"out");source,_:=makeSet(t);target,_:=makeSet(t)
 release:=make(chan struct{});defer close(release)
 for i:=0;i<4;i++{_,sub,e:=DispatchLocal(source,j,task(fmt.Sprintf("busy-%d",i)),"p1",func(journal.Task)error{<-release;return nil});if e!=nil||sub.PoolID!=i{t.Fatalf("busy %d: %+v %v",i,sub,e)}}
 x:=task("remote");_,sub,e:=DispatchLocal(source,j,x,"p1",func(journal.Task)error{t.Error("must not run locally");return nil});if !errors.Is(e,ErrNoCapacity)||sub.Done!=nil{t.Fatalf("sub=%+v e=%v",sub,e)}
 if _,e=journal.SubmitInput(j,input,x,time.Second);e!=nil{t.Fatal(e)}
 it,_:=shmqueue.NewLeaseToken();il,e:=input.Lease(it,time.Second);if e!=nil{t.Fatal(e)}
 if _,e=journal.HandleInputLease(j,input,il,it);e!=nil{t.Fatal(e)}
 if _,e=journal.DispatchOutput(j,output,x.TaskID,"p2",time.Second);e!=nil{t.Fatal(e)}
 ot,_:=shmqueue.NewLeaseToken();ol,e:=output.Lease(ot,time.Second);if e!=nil{t.Fatal(e)}
 result,sub,e:=HandleOutput(target,j,output,ol,ot,"p2",func(got journal.Task)error{if got!=x{return errors.New("task changed")};return nil});if e!=nil||!result.Accepted||result.Duplicate{t.Fatalf("result=%+v err=%v",result,e)}
 if e=await(t,sub);e!=nil{t.Fatal(e)}
 r,e:=j.Get(x.TaskID);if e!=nil||r.State!=journal.Completed||r.TargetProcessInstanceID!="p2"{t.Fatalf("r=%+v err=%v",r,e)}
 if _,e=output.Read();!errors.Is(e,shmqueue.ErrEmpty){t.Fatal(e)}
}

//go:build linux

package mockdatasdk

import (
 "bufio"
 "bytes"
 "context"
 "crypto/sha256"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "net"
 "os"
 "os/exec"
 "path/filepath"
 "strings"
 "testing"
 "time"

 shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
 notify "github.com/10wvw01/Pheromone-mini/poc/02-queue-notify"
 journal "github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack"
 mockpools "github.com/10wvw01/Pheromone-mini/poc/04-mock-pools"
)

const taskID="mock-e2e-task"
const sourceID="process-1"
const targetID="process-2"

type names struct{socket,load,input,out1,out2,journal,data string}
func envNames()names{return names{os.Getenv("P5_SOCKET"),os.Getenv("P5_LOAD"),os.Getenv("P5_INPUT"),os.Getenv("P5_OUT1"),os.Getenv("P5_OUT2"),os.Getenv("P5_JOURNAL"),os.Getenv("P5_DATA")}}
func(n names)env()[]string{return []string{"P5_SOCKET="+n.socket,"P5_LOAD="+n.load,"P5_INPUT="+n.input,"P5_OUT1="+n.out1,"P5_OUT2="+n.out2,"P5_JOURNAL="+n.journal,"P5_DATA="+n.data}}
func(n names)specs()[]notify.QueueSpec{return []notify.QueueSpec{{ID:"input",Name:n.input,Capacity:16,MaxBytes:1024},{ID:"out1",Name:n.out1,Capacity:16,MaxBytes:1024},{ID:"out2",Name:n.out2,Capacity:16,MaxBytes:1024}}}
func payload()[]byte{return bytes.Repeat([]byte("0123456789ABCDEF"),640)} // 10240 bytes
func digest(data []byte)string{h:=sha256.Sum256(data);return hex.EncodeToString(h[:])}

type snapshot struct{
 Process string
 PID int
 CPUAvailableMilli int
 MemoryAvailableBytes int64
 PoolIdle [4]int
}
func sample(id string,pools mockpools.PoolSet)(snapshot,error){
 // CPU and memory are deterministic mock values. Actual worker counts come
 // from the independent pools. This is not a real CPU/memory sampler benchmark.
 s:=snapshot{Process:id,PID:os.Getpid(),CPUAvailableMilli:400,MemoryAvailableBytes:64*1024*1024}
 for i,p:=range pools{n,e:=p.IdleWorkers();if e!=nil{return s,e};s.PoolIdle[i]=n};return s,nil
}
func idle(s snapshot)int{n:=0;for _,x:=range s.PoolIdle{n+=x};return n}
func choose(loads []snapshot)string{
 best:="";max:=0
 for _,s:=range loads{if s.CPUAvailableMilli<100||s.MemoryAvailableBytes<16*1024*1024{continue};if n:=idle(s);n>max{best,max=s.Process,n}}
 return best
}
func report(path string,s snapshot)error{
 c,err:=net.DialTimeout("unix",path,3*time.Second);if err!=nil{return err};defer c.Close()
 _=c.SetDeadline(time.Now().Add(5*time.Second))
 if err=json.NewEncoder(c).Encode(s);err!=nil{return err}
 line,err:=bufio.NewReader(c).ReadString('\n');if err!=nil{return err};if line!="OK\n"{return fmt.Errorf("load report rejected: %q",line)};return nil
}
func newPools()(mockpools.PoolSet,func()){
 var pools mockpools.PoolSet;var actual [4]*mockpools.Pool
 for i:=range actual{actual[i]=mockpools.NewPool(1);pools[i]=actual[i]}
 return pools,func(){for _,p:=range actual{p.Close()}}
}
func waitLease(ctx context.Context,q *shmqueue.Queue,sub *notify.Subscription)(shmqueue.MessageLease,shmqueue.LeaseToken,error){
 for{
  token,err:=shmqueue.NewLeaseToken();if err!=nil{return shmqueue.MessageLease{},token,err}
  lease,err:=q.Lease(token,5*time.Second);if err==nil{return lease,token,nil}
  if !errors.Is(err,shmqueue.ErrEmpty)&&!errors.Is(err,shmqueue.ErrLeased){return lease,token,err}
  if err=sub.Wait(ctx);err!=nil{return lease,token,err}
 }
}
func openJournal(t *testing.T,n names)*journal.Journal{t.Helper();j,e:=journal.Open(n.journal);if e!=nil{t.Fatal(e)};return j}
func openQueue(t *testing.T,name string)*shmqueue.Queue{t.Helper();q,e:=shmqueue.OpenQueue(name);if e!=nil{t.Fatal(e)};return q}
func subscribe(t *testing.T,path,id string)*notify.Subscription{t.Helper();s,e:=notify.Subscribe(path,id);if e!=nil{t.Fatal(e)};return s}
func notifyQueue(t *testing.T,path,id string){t.Helper();if _,e:=notify.Notify(path,id);e!=nil{t.Fatal(e)}}
func waitDone(t *testing.T,s mockpools.Submission){t.Helper();if s.Done==nil{t.Fatal("no worker submission")};select{case e:=<-s.Done:if e!=nil{t.Fatal(e)};case <-time.After(6*time.Second):t.Fatal("worker completion timeout")}}

// Each role runs in a separate Linux OS process using the actual SHM and UDS
// PoC libraries. Actor/SDK/trigger and the scheduler orchestration are minimal
// test harnesses; this is not the production engine implementation.
func TestProcessHelper(t *testing.T){
 role:=os.Getenv("P5_ROLE");if role==""{return};n:=envNames()
 switch role{
 case "queue":
  s,e:=notify.StartServer(n.socket,n.specs());if e!=nil{t.Fatal(e)};defer s.Close()
  j,e:=journal.OpenOrCreate(n.journal,32);if e!=nil{t.Fatal(e)};defer j.Close()
  fmt.Printf("QUEUE_READY %d\n",os.Getpid());select{}
 case "node":
  runNode(t,n)
 case "source":
  runSource(t,n)
 case "target":
  runTarget(t,n)
 default:t.Fatal("unknown role",role)
 }
}

func runNode(t *testing.T,n names){
 j:=openJournal(t,n);defer j.Close()
 in:=openQueue(t,n.input);defer in.Close()
 out:=openQueue(t,n.out2);defer out.Close()
 sub:=subscribe(t,n.socket,"input");defer sub.Close()
 addr:=&net.UnixAddr{Name:n.load,Net:"unix"};ln,e:=net.ListenUnix("unix",addr);if e!=nil{t.Fatal(e)};defer ln.Close()
 _=ln.SetDeadline(time.Now().Add(12*time.Second))
 fmt.Printf("NODE_READY %d\n",os.Getpid())
 var loads []snapshot;seen:=map[string]bool{}
 for i:=0;i<2;i++{
  conn,e:=ln.AcceptUnix();if e!=nil{t.Fatal(e)}
  _=conn.SetDeadline(time.Now().Add(5*time.Second))
  var s snapshot;e=json.NewDecoder(conn).Decode(&s)
  if e==nil&&(s.Process==sourceID||s.Process==targetID)&&!seen[s.Process]{
   seen[s.Process]=true;loads=append(loads,s);_,e=fmt.Fprintln(conn,"OK")
  }else if e==nil{e=errors.New("invalid or duplicate load identity")}
  _=conn.Close();if e!=nil{t.Fatal(e)}
 }
 for _,s:=range loads{if s.Process==sourceID&&idle(s)!=0||s.Process==targetID&&idle(s)!=4{t.Fatalf("unexpected live worker snapshot: %+v",s)}}
 selected:=choose(loads);if selected!=targetID{t.Fatalf("selected %s, want %s",selected,targetID)}
 ctx,cancel:=context.WithTimeout(context.Background(),8*time.Second);defer cancel()
 lease,token,e:=waitLease(ctx,in,sub);if e!=nil{t.Fatal(e)}
 if len(lease.Payload)>1024{t.Fatal("unexpected payload size")}
 rec,e:=journal.HandleInputLease(j,in,lease,token);if e!=nil{t.Fatal(e)}
 if rec.Task.TaskID!=taskID||rec.Task.SourceProcessInstanceID!=sourceID{t.Fatalf("unexpected input: %+v",rec.Task)}
 if _,e=journal.DispatchOutput(j,out,rec.Task.TaskID,selected,time.Second);e!=nil{t.Fatal(e)}
 notifyQueue(t,n.socket,"out2")
 fmt.Printf("NODE_DISPATCHED %s %s\n",selected,rec.Task.DataRef)
}

// A minimal actor/SDK/trigger fixture; the actual engine's trigger and API
// wiring remain production-integration work.
func trigger(bucket,key,ref string)(journal.Task,error){
 if bucket!="normalized"||key!="ready"{return journal.Task{},errors.New("no trigger match")}
 return journal.Task{TaskID:taskID,SourceProcessInstanceID:sourceID,FuncName:"consume",SOName:"mock.so",DataRef:ref},nil
}
func runSource(t *testing.T,n names){
 j:=openJournal(t,n);defer j.Close()
 in:=openQueue(t,n.input);defer in.Close()
 pools,closePools:=newPools();defer closePools()
 ref,e:=Write(n.data,payload());if e!=nil{t.Fatal(e)}
 block:=make(chan struct{});released:=false
 defer func(){if !released{close(block)}}()
 var holds []mockpools.Submission
 for i:=0;i<4;i++{
  x:=journal.Task{TaskID:fmt.Sprintf("busy-%d",i),SourceProcessInstanceID:sourceID,FuncName:"hold",SOName:"mock.so",DataRef:ref}
  _,sub,e:=mockpools.DispatchLocal(pools,j,x,sourceID,func(journal.Task)error{<-block;return nil})
  if e!=nil||sub.PoolID!=i{t.Fatalf("source occupation: %+v %v",sub,e)}
  holds=append(holds,sub)
 }
 s,e:=sample(sourceID,pools);if e!=nil{t.Fatal(e)};if e=report(n.load,s);e!=nil{t.Fatal(e)}
 x,e:=trigger("normalized","ready",ref);if e!=nil{t.Fatal(e)}
 _,sub,e:=mockpools.DispatchLocal(pools,j,x,sourceID,func(journal.Task)error{return errors.New("must not execute locally")})
 if !errors.Is(e,mockpools.ErrNoCapacity)||sub.Done!=nil{t.Fatalf("expected cross-process fallback: %+v %v",sub,e)}
 if _,e=journal.SubmitInput(j,in,x,time.Second);e!=nil{t.Fatal(e)}
 notifyQueue(t,n.socket,"input")
 fmt.Printf("SOURCE_SUBMITTED %d %s\n",os.Getpid(),ref)
 // Test orchestration only: wait for the remote task before freeing fillers.
 deadline:=time.Now().Add(10*time.Second)
 for{
  r,e:=j.Get(taskID);if e!=nil{t.Fatal(e)}
  if r.State==journal.Completed{break}
  if r.State==journal.Failed||time.Now().After(deadline){t.Fatalf("remote task not completed: %+v",r)}
  time.Sleep(5*time.Millisecond)
 }
 close(block);released=true
 for _,h:=range holds{waitDone(t,h)}
}
type receipt struct{PID int;TaskID,Ref,SHA256 string;Bytes int;PoolID int}
func runTarget(t *testing.T,n names){
 j:=openJournal(t,n);defer j.Close()
 q:=openQueue(t,n.out2);defer q.Close()
 sub:=subscribe(t,n.socket,"out2");defer sub.Close()
 pools,closePools:=newPools();defer closePools()
 s,e:=sample(targetID,pools);if e!=nil{t.Fatal(e)};if e=report(n.load,s);e!=nil{t.Fatal(e)}
 fmt.Printf("TARGET_READY %d\n",os.Getpid())
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second);defer cancel()
 lease,token,e:=waitLease(ctx,q,sub);if e!=nil{t.Fatal(e)}
 var result receipt
 admission,submission,e:=mockpools.HandleOutput(pools,j,q,lease,token,targetID,func(task journal.Task)error{
  data,e:=Read(task.DataRef);if e!=nil{return e}
  if !bytes.Equal(data,payload()){return errors.New("SHM payload differs")}
  result=receipt{PID:os.Getpid(),TaskID:task.TaskID,Ref:task.DataRef,SHA256:digest(data),Bytes:len(data)}
  return nil
 })
 if e!=nil||!admission.Accepted||admission.Duplicate{t.Fatalf("remote admission: %+v %v",admission,e)}
 waitDone(t,submission);result.PoolID=submission.PoolID
 b,e:=json.Marshal(result);if e!=nil{t.Fatal(e)};fmt.Printf("TARGET_RESULT %s\n",b)
}

type child struct{cmd *exec.Cmd;lines chan string;done chan struct{};err error}
func start(t *testing.T,ctx context.Context,n names,role string)*child{
 t.Helper();cmd:=exec.CommandContext(ctx,os.Args[0],"-test.run=^TestProcessHelper$")
 cmd.Env=append(os.Environ(),append(n.env(),"P5_ROLE="+role)...)
 pipe,e:=cmd.StdoutPipe();if e!=nil{t.Fatal(e)};cmd.Stderr=cmd.Stdout
 c:=&child{cmd:cmd,lines:make(chan string,64),done:make(chan struct{})}
 if e=cmd.Start();e!=nil{t.Fatal(e)}
 go func(){sc:=bufio.NewScanner(pipe);for sc.Scan(){c.lines<-sc.Text()};close(c.lines);c.err=cmd.Wait();close(c.done)}()
 t.Cleanup(func(){_ = cmd.Process.Kill();<-c.done})
 return c
}
func(c *child)expect(t *testing.T,ctx context.Context,prefix string)string{
 t.Helper();var lines []string
 for{select{
 case l,ok:=<-c.lines:if !ok{t.Fatalf("child %d closed before %s: %v",c.cmd.Process.Pid,prefix,lines)};lines=append(lines,l);if strings.HasPrefix(l,prefix){return strings.TrimPrefix(l,prefix)}
 case <-ctx.Done():t.Fatalf("timeout waiting for %s: %v",prefix,lines)
 }}
}
func(c *child)wait(t *testing.T,ctx context.Context){t.Helper();select{case <-c.done:if c.err!=nil{t.Fatal(c.err)};case <-ctx.Done():t.Fatal(ctx.Err())}}

func TestMockDataSDKFourProcessFlow(t *testing.T){
 dir,e:=os.MkdirTemp("","p5-");if e!=nil{t.Fatal(e)};t.Cleanup(func(){_ = os.RemoveAll(dir)})
 prefix:=fmt.Sprintf("/poc5_%d_%d",os.Getpid(),time.Now().UnixNano())
 n:=names{socket:filepath.Join(dir,"q.sock"),load:filepath.Join(dir,"load.sock"),input:prefix+"_in",out1:prefix+"_out1",out2:prefix+"_out2",journal:prefix+"_j",data:prefix+"_data"}
 t.Cleanup(func(){for _,name:=range []string{n.input,n.out1,n.out2,n.journal,n.data}{if e:=shmqueue.UnlinkRegion(name);e!=nil{t.Error(e)}}})
 ctx,cancel:=context.WithTimeout(context.Background(),25*time.Second);defer cancel()
 qproc:=start(t,ctx,n,"queue");qproc.expect(t,ctx,"QUEUE_READY ")
 node:=start(t,ctx,n,"node");node.expect(t,ctx,"NODE_READY ")
 target:=start(t,ctx,n,"target");target.expect(t,ctx,"TARGET_READY ")
 source:=start(t,ctx,n,"source")
 submitted:=strings.Fields(source.expect(t,ctx,"SOURCE_SUBMITTED "))
 if len(submitted)!=2{t.Fatalf("source result=%v",submitted)}
 ref:=submitted[1]
 dispatched:=strings.Fields(node.expect(t,ctx,"NODE_DISPATCHED "))
 if len(dispatched)!=2||dispatched[0]!=targetID||dispatched[1]!=ref{t.Fatalf("node changed ref: %v",dispatched)}
 var got receipt
 if e=json.Unmarshal([]byte(target.expect(t,ctx,"TARGET_RESULT ")),&got);e!=nil{t.Fatal(e)}
 if got.PID!=target.cmd.Process.Pid||got.TaskID!=taskID||got.Ref!=ref||got.SHA256!=digest(payload())||got.Bytes!=10240||got.PoolID!=0{t.Fatalf("unexpected receipt: %+v",got)}
 ids:=map[int]bool{};for _,c:=range []*child{qproc,node,target,source}{ids[c.cmd.Process.Pid]=true};if len(ids)!=4{t.Fatal("roles must be separate OS processes")}
 source.wait(t,ctx);target.wait(t,ctx);node.wait(t,ctx)
 j:=openJournal(t,n);defer j.Close();r,e:=j.Get(taskID)
 if e!=nil||r.State!=journal.Completed||r.TargetProcessInstanceID!=targetID||r.Task.DataRef!=ref||r.ExecutionAttempt!=1{t.Fatalf("journal=%+v err=%v",r,e)}
 for _,name:=range []string{n.input,n.out1,n.out2}{q:=openQueue(t,name);_,e=q.Read();_ = q.Close();if !errors.Is(e,shmqueue.ErrEmpty){t.Fatalf("queue not empty: %s %v",name,e)}}
 t.Logf("queuePID=%d nodePID=%d sourcePID=%d targetPID=%d bytes=%d sha256=%s journal=%s",qproc.cmd.Process.Pid,node.cmd.Process.Pid,source.cmd.Process.Pid,target.cmd.Process.Pid,got.Bytes,got.SHA256,r.State)
}
func TestMockDataSDKRangeValidation(t *testing.T){
 name:=fmt.Sprintf("/poc5_range_%d_%d",os.Getpid(),time.Now().UnixNano())
 ref,e:=Write(name,[]byte("valid"));if e!=nil{t.Fatal(e)};defer shmqueue.UnlinkRegion(name)
 got,e:=Read(ref);if e!=nil||string(got)!="valid"{t.Fatalf("%q %v",got,e)}
 for _,bad:=range []string{"bad",name+":-1:2",name+":8:1000",name+":8:0"}{if _,e:=Read(bad);e==nil{t.Fatalf("accepted bad ref %s",bad)}}
}

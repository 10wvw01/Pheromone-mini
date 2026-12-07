//go:build linux

package mockdatasdk

import (
 "errors"
 "fmt"
 "strconv"
 "strings"

 shmqueue "github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue"
)

// Ref is intentionally opaque outside this mock Data SDK. The string format
// is a test fixture, NOT a proposed production Data SDK address representation.
func Write(name string, data []byte) (string, error) {
 if len(data)==0 || strings.Contains(name,":"){return "",errors.New("invalid mock data object")}
 const offset=8
 r,err:=shmqueue.CreateRegion(name,int64(offset+len(data)))
 if err!=nil{return "",err}
 err=r.WithLock(func(mem []byte)error{copy(mem[offset:],data);return nil})
 closeErr:=r.Close()
 if err!=nil||closeErr!=nil{_ = shmqueue.UnlinkRegion(name);return "",errors.Join(err,closeErr)}
 return fmt.Sprintf("%s:%d:%d",name,offset,len(data)),nil
}

func Read(ref string)([]byte,error){
 parts:=strings.Split(ref,":")
 if len(parts)!=3{return nil,errors.New("invalid mock reference")}
 off,e1:=strconv.Atoi(parts[1]);n,e2:=strconv.Atoi(parts[2])
 if e1!=nil||e2!=nil||off<0||n<=0{return nil,errors.New("invalid mock range")}
 r,err:=shmqueue.OpenRegion(parts[0]);if err!=nil{return nil,err};defer r.Close()
 var data []byte
 err=r.WithLock(func(mem []byte)error{
  if off>len(mem)||n>len(mem)-off{return errors.New("reference out of range")}
  data=append([]byte(nil),mem[off:off+n]...);return nil
 })
 return data,err
}

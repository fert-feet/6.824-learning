package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// 实现 key sort
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	coordSockName = sockname

	for {
		resp := GetTaskResp{}

		if !call("Coordinator.GetTask", &GetTaskReq{}, &resp) {
			return
		}

		switch resp.TaskType {
		case MapTask:
			if err := doMap(resp, mapf); err == nil {
				report(MapTask, resp.TaskID)
			}
		case ReduceTask:
			if err := doReduce(resp, reducef); err == nil {
				report(ReduceTask, resp.TaskID)
			}
		case WaitTask:
			time.Sleep(time.Second)
		case ExitTask:
			return
		}
	}
}

func report(taskType int, taskId int) {
	req := ReportReq{}
	req.TaskID = taskId
	req.TaskType = taskType

	call("Coordinator.Report", &req, &ReportResp{})
}

func writeAtomic(finalName string, write func(w io.Writer) error) error {
	f, err := os.CreateTemp(".", "strtmp.*")
	if err != nil {
		return err
	}

	defer os.Remove(f.Name())
	defer f.Close()

	if err := write(f); err != nil {
		return err
	}

	if err := f.Close(); err != nil {
		return err
	}

	return os.Rename(f.Name(), finalName)
}

func doReduce(reply GetTaskResp, reducef func(string, []string) string) error {
	allKVs := []KeyValue{}

	for x := range reply.NMap {
		fileName := fmt.Sprintf("mr-%d-%d", x, reply.TaskID)

		r, err := os.Open(fileName)

		if err != nil && os.IsNotExist(err) {
			continue
		}

		if err != nil {
			return err
		}

		dec := json.NewDecoder(r)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}

			allKVs = append(allKVs, kv)
		}

		r.Close()
	}

	mapKV := collectKeyValues(allKVs)
	resKVs := []KeyValue{}

	for k, v := range mapKV {
		kv := KeyValue{k, reducef(k, v)}
		resKVs = append(resKVs, kv)
	}

	err := writeAtomic(fmt.Sprintf("mr-out-%d", reply.TaskID), func(w io.Writer) error {

		for _, kv := range resKVs {
			if _, err := fmt.Fprintf(w, "%v %v\n", kv.Key, kv.Value); err != nil {
				return err
			}
		}

		return nil
	})

	if err != nil {
		return err
	}

	return nil
}

func collectKeyValues(kvs []KeyValue) map[string][]string {
	resMap := map[string][]string{}

	for _, kv := range kvs {
		resMap[kv.Key] = append(resMap[kv.Key], kv.Value)
	}

	return resMap
}

func doMap(reply GetTaskResp, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(reply.FileName)
	if err != nil {
		return err
	}

	buckets := make([][]KeyValue, reply.NReduce)

	kvs := mapf(reply.FileName, string(content))
	for _, kv := range kvs {
		y := ihash(kv.Key) % reply.NReduce
		buckets[y] = append(buckets[y], kv)
	}

	// 写 mr-maptaskid-桶
	for y := range buckets {
		if len(buckets[y]) == 0 {
			continue
		}
		err := writeAtomic(fmt.Sprintf("mr-%d-%d", reply.TaskID, y), func(w io.Writer) error {
			enc := json.NewEncoder(w)

			for _, kv := range buckets[y] {
				if err := enc.Encode(&kv); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

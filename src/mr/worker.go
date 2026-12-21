package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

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

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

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

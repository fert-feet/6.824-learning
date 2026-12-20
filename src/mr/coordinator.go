package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const (
	idle = iota
	processing
	done
)

type Task struct {
	state     int // idle, processing, done
	startTime time.Time
}

type Coordinator struct {
	files       []string
	nMap        int // len(files)
	nReduce     int
	mapTasks    []Task
	reduceTasks []Task
	mu          sync.Mutex
}

func (c *Coordinator) GetTask(args *GetTaskReq, reply *GetTaskResp) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// All Task Done?
	flag := true

	for index, mapTask := range c.mapTasks {
		if mapTask.state == idle || (mapTask.state == processing && time.Since(mapTask.startTime) > 10*time.Second) {
			c.mapTasks[index].state = processing
			c.mapTasks[index].startTime = time.Now()

			reply.TaskType = MapTask
			reply.FileName = c.files[index]
			reply.TaskID = index
			reply.NReduce = c.nReduce
			reply.NMap = len(c.files)
			return nil
		}

		if mapTask.state == processing {
			flag = false
			continue
		}
	}

	if !flag {
		reply.TaskType = WaitTask
		return nil
	}

	for index, reduceTask := range c.reduceTasks {
		if reduceTask.state == idle || (reduceTask.state == processing && time.Since(reduceTask.startTime) > 10*time.Second) {
			c.reduceTasks[index].state = processing
			c.reduceTasks[index].startTime = time.Now()

			reply.TaskType = ReduceTask
			reply.TaskID = index
			reply.NReduce = c.nReduce
			reply.NMap = len(c.files)
			return nil
		}

		if reduceTask.state == processing {
			flag = false
			continue
		}
	}

	if !flag {
		reply.TaskType = WaitTask
		return nil
	}

	reply.TaskType = ExitTask
	return nil
}

func (c *Coordinator) Report(args *ReportReq, reply *ReportResp) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == MapTask {
		c.mapTasks[args.TaskID].state = done
		return nil
	}

	if args.TaskType == ReduceTask {
		c.reduceTasks[args.TaskID].state = done
		return nil
	}

	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, task := range c.reduceTasks {
		if task.state != done {
			return false
		}
	}

	return true
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	c.files = files
	c.nReduce = nReduce
	c.nMap = len(files)

	mapTasks := make([]Task, c.nMap)
	reduceTasks := make([]Task, c.nReduce)

	c.mapTasks = mapTasks
	c.reduceTasks = reduceTasks

	c.server(sockname)
	return &c
}

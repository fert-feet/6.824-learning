package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// 任务类型
const (
	MapTask = iota
	ReduceTask
	WaitTask
	ExitTask
)

type GetTaskResp struct {
	TaskType int    // 任务类型，以上四个之一
	TaskID   int    // 输入文件列表里的下标，0 到 M-1，第 X 个文件对应 Map 任务 X，写出来的中间文件是 mr-X-Y，Reduce 对应 Y
	FileName string // 输入文件名（Map 要用）
	NMap     int    // Map 任务总数，Reduce 知道读几个中间文件
	NReduce  int    // Reduce 任务数, Map 知道分几个桶
}

type GetTaskReq struct{}

type ReportResp struct{}

type ReportReq struct {
	TaskType int // 任务类型，Map 或 Reduce
	TaskID   int
}

package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "time"
import "sync"

type TaskState int

const (
	Idle TaskState = iota
    InProgress
    Done
)

type CoordinatorState int
const (
	MapPhase CoordinatorState = iota
    ReducePhase
    AllDone
)

type Task struct {
	ID        int
    State     TaskState
    StartTime time.Time
	LastBeat  time.Time
    FileName  string
	TaskID    int
}

type Coordinator struct {
	// Your definitions here.
	mapTasks     []Task
	reduceTasks  []Task
	mu           sync.Mutex
	state        CoordinatorState
	nReduce      int
	files        []string
	workcnt      int
}

// Your code here -- RPC handlers for the worker to call.
const TaskTimeout = 5 * time.Second

func (c *Coordinator) tick() {
	now := time.Now()

	switch c.state {
	case MapPhase:
		for i := range c.mapTasks {
			t := &c.mapTasks[i]
			if t.State == InProgress && now.Sub(t.LastBeat) > TaskTimeout {
				t.State = Idle
				t.StartTime = time.Time{}
				t.LastBeat = time.Time{}
			}
		}
	case ReducePhase:
		for i := range c.reduceTasks {
			t := &c.reduceTasks[i]
			if t.State == InProgress && now.Sub(t.LastBeat) > TaskTimeout {
				t.State = Idle
				t.StartTime = time.Time{}
				t.LastBeat = time.Time{}
			}
		}
	}
}

func (c *Coordinator) GetTask(args *TaskArgs, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.tick()

	reply.NReduce = c.nReduce
	reply.NMap = len(c.files)

	if c.state == AllDone {
		reply.TaskType = ExitTask
		return nil
	}

	if c.state == MapPhase {
		for i := range c.mapTasks {
			if c.mapTasks[i].State == Idle {
				c.mapTasks[i].State = InProgress
				c.mapTasks[i].StartTime = time.Now()
				c.mapTasks[i].LastBeat = time.Now()

				reply.TaskType = MapTask
				reply.Task = c.mapTasks[i]
				return nil
			}
		}

		allDone := true
		for i := range c.mapTasks {
			if c.mapTasks[i].State != Done {
				allDone = false
				break
			}
		}
		if allDone {
			c.state = ReducePhase
		}

		reply.TaskType = WaitTask
		return nil
	}

	// Reduce 阶段
	if c.state == ReducePhase {
		for i := range c.reduceTasks {
			if c.reduceTasks[i].State == Idle {
				c.reduceTasks[i].State = InProgress
				c.reduceTasks[i].StartTime = time.Now()
				c.reduceTasks[i].LastBeat = time.Now()

				reply.TaskType = ReduceTask
				reply.Task = c.reduceTasks[i]
				return nil
			}
		}

		allDone := true
		for i := range c.reduceTasks {
			if c.reduceTasks[i].State != Done {
				allDone = false
				break
			}
		}
		if allDone {
			c.state = AllDone
			reply.TaskType = ExitTask
			return nil
		}

		reply.TaskType = WaitTask
		return nil
	}

	reply.TaskType = WaitTask
	return nil
}

func (c *Coordinator) Heartbeat(args *HeartbeatArgs, reply *HeartbeatReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()

	switch args.TaskType {
	case MapTask:
		if args.TaskID >= 0 && args.TaskID < len(c.mapTasks) {
			t := &c.mapTasks[args.TaskID]
			if t.State == InProgress {
				t.LastBeat = now
			}
		}
	case ReduceTask:
		if args.TaskID >= 0 && args.TaskID < len(c.reduceTasks) {
			t := &c.reduceTasks[args.TaskID]
			if t.State == InProgress {
				t.LastBeat = now
			}
		}
	}
	return nil
}

func (c *Coordinator) ReportDone(args *ReportDoneArgs, reply *ReportDoneReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.TaskType {
	case MapTask:
		if args.TaskID >= 0 && args.TaskID < len(c.mapTasks) {
			c.mapTasks[args.TaskID].State = Done
		}
	case ReduceTask:
		if args.TaskID >= 0 && args.TaskID < len(c.reduceTasks) {
			c.reduceTasks[args.TaskID].State = Done
		}
	}
	return nil
}

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}


//
// start a thread that listens for RPCs from worker.go
//
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
	// Your code here.
	c.mu.Lock()
    defer c.mu.Unlock()

	return c.state == AllDone
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.files = files
	c.nReduce = nReduce
	c.state = MapPhase
	n := len(files);

	c.mapTasks = make([]Task, len(files))
	for i := 0; i < n; i++ {
		c.mapTasks[i] = Task{
			ID:        i,
			State:     Idle,
			StartTime: time.Time{},
			LastBeat:  time.Time{},
			FileName:  files[i],
			TaskID:    i,
		}
	}

	c.reduceTasks = make([]Task, nReduce)
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = Task{
			ID:    i,
			State: Idle,
			TaskID: i,
		}
	}

	c.server()
	return &c
}

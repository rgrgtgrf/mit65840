package mr

import (
    "encoding/json"
    "fmt"
    "hash/fnv"
    "io"
    "log"
    "net/rpc"
    "os"
    "sort"
	"time"
)


//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

func doMap(filename string, mapID int, nReduce int, mapf func(string, string) []KeyValue) error {
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}
	content, err := io.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}
	file.Close()

	kva := mapf(filename, string(content))

	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % nReduce
		buckets[r] = append(buckets[r], kv)
	}

	for r := 0; r < nReduce; r++ {
		final := fmt.Sprintf("mr-%d-%d", mapID, r)

		tmp, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			return fmt.Errorf("create temp: %w", err)
		}

		enc := json.NewEncoder(tmp)
		for _, kv := range buckets[r] {
			if err := enc.Encode(&kv); err != nil {
				tmp.Close()
				os.Remove(tmp.Name())
				return fmt.Errorf("encode %s: %w", final, err)
			}
		}

		if err := tmp.Close(); err != nil {
			os.Remove(tmp.Name())
			return fmt.Errorf("close temp: %w", err)
		}
		if err := os.Rename(tmp.Name(), final); err != nil {
			os.Remove(tmp.Name())
			return fmt.Errorf("rename to %s: %w", final, err)
		}
	}

	return nil
}

func doReduce(reduceID int, nMap int, reducef func(string, []string) string) error {
	intermediate := []KeyValue{}

	for m := 0; m < nMap; m++ {
		fname := fmt.Sprintf("mr-%d-%d", m, reduceID)
		f, err := os.Open(fname)
		if err != nil {
			return fmt.Errorf("open %s: %w", fname, err)
		}

		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			err := dec.Decode(&kv)
			if err == io.EOF {
				break
			}
			if err != nil {
				f.Close()
				return fmt.Errorf("decode %s: %w", fname, err)
			}
			intermediate = append(intermediate, kv)
		}
		f.Close()
	}

	sort.Sort(ByKey(intermediate))

	ofile, err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		return fmt.Errorf("create temp out: %w", err)
	}

	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)

		i = j
	}

	final := fmt.Sprintf("mr-out-%d", reduceID)
	if err := ofile.Close(); err != nil {
		os.Remove(ofile.Name())
		return fmt.Errorf("close out temp: %w", err)
	}
	if err := os.Rename(ofile.Name(), final); err != nil {
		os.Remove(ofile.Name())
		return fmt.Errorf("rename to %s: %w", final, err)
	}

	return nil
}

func reportDone(taskType TaskType, taskID int) {
	args := ReportDoneArgs{TaskType: taskType, TaskID: taskID}
	reply := ReportDoneReply{}
	call("Coordinator.ReportDone", &args, &reply)
}

func startHeartbeat(taskType TaskType, taskID int, stopCh <-chan struct{}) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			args := HeartbeatArgs{TaskType: taskType, TaskID: taskID}
			reply := HeartbeatReply{}
			call("Coordinator.Heartbeat", &args, &reply)
		}
	}
}

//
// main/mrworker.go calls this function.
//
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
	for {
		args := TaskArgs{}
		reply := TaskReply{}
		ok := call("Coordinator.GetTask", &args, &reply)

		if !ok {
			log.Fatalf("call failed!\n")
		}

		switch reply.TaskType {
		case MapTask:
			stopCh := make(chan struct{})
			go startHeartbeat(MapTask, reply.Task.TaskID, stopCh)
		
			_ = doMap(reply.Task.FileName, reply.Task.TaskID, reply.NReduce, mapf)
		
			close(stopCh)
			reportDone(MapTask, reply.Task.TaskID)
		
		case ReduceTask:
			stopCh := make(chan struct{})
			go startHeartbeat(ReduceTask, reply.Task.ID, stopCh)
		
			_ = doReduce(reply.Task.ID, reply.NMap, reducef)
		
			close(stopCh)
			reportDone(ReduceTask, reply.Task.ID)
		
		case WaitTask:
			time.Sleep(200 * time.Millisecond)
		
		case ExitTask:
			return
		}
	}
}

//
// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}

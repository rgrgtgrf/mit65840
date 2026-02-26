package kvraft

import (
	"bytes"
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/tester1"
)

type kvEntry struct {
	Value   string
	Version rpc.Tversion
}

type KVServer struct {
	me   int
	dead int32 // set by Kill()
	rsm  *rsm.RSM

	// Your definitions here.
	db map[string]kvEntry
	mu   sync.Mutex
}

// To type-cast req to the right type, take a look at Go's type switches or type
// assertions below:
//
// https://go.dev/tour/methods/16
// https://go.dev/tour/methods/15
func (kv *KVServer) DoOp(req any) any {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	switch x := req.(type) {

	case rpc.GetArgs:
		ent, ok := kv.db[x.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey, Value: "", Version: 0}
		}
		return rpc.GetReply{Err: rpc.OK, Value: ent.Value, Version: ent.Version}

	case *rpc.GetArgs:
		ent, ok := kv.db[x.Key]
		if !ok {
			return rpc.GetReply{Err: rpc.ErrNoKey, Value: "", Version: 0}
		}
		return rpc.GetReply{Err: rpc.OK, Value: ent.Value, Version: ent.Version}

	case rpc.PutArgs:
		ent, ok := kv.db[x.Key]
		var cur rpc.Tversion = 0
		if ok {
			cur = ent.Version
		}
		if x.Version != cur {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		kv.db[x.Key] = kvEntry{Value: x.Value, Version: cur + 1}
		return rpc.PutReply{Err: rpc.OK}

	case *rpc.PutArgs:
		ent, ok := kv.db[x.Key]
		var cur rpc.Tversion = 0
		if ok {
			cur = ent.Version
		}
		if x.Version != cur {
			return rpc.PutReply{Err: rpc.ErrVersion}
		}
		kv.db[x.Key] = kvEntry{Value: x.Value, Version: cur + 1}
		return rpc.PutReply{Err: rpc.OK}

	default:
		// 理论上不会走到这
		return rpc.ErrWrongLeader
	}
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	_ = e.Encode(kv.db)
	return w.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	if len(data) == 0 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var db map[string]kvEntry
	if d.Decode(&db) != nil {
		return
	}

	kv.mu.Lock()
	kv.db = db
	kv.mu.Unlock()
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a GetReply: rep.(rpc.GetReply)
	err, val := kv.rsm.Submit(*args)

    // 只要不是 OK，就不要去解析 val（val 很可能是 nil）
    if err != rpc.OK {
        reply.Err = err // ErrWrongLeader / ErrMaybe / 其他
        return
    }

    // err==OK：真正的业务结果在 val 里
    switch x := val.(type) {
    case rpc.GetReply:
        *reply = x
    case *rpc.GetReply:
        *reply = *x
    default:
        // 防御：不该发生，避免 panic
        reply.Err = rpc.ErrMaybe
    }
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	// Your code here. Use kv.rsm.Submit() to submit args
	// You can use go's type casts to turn the any return value
	// of Submit() into a PutReply: rep.(rpc.PutReply)
	err, val := kv.rsm.Submit(*args)

    // 只要不是 OK，就不要去解析 val
    if err != rpc.OK {
        reply.Err = err // ErrWrongLeader / ErrMaybe / 其他
        return
    }

    // err==OK：Put 的 ErrVersion/OK 在 val 里
    switch x := val.(type) {
    case rpc.PutReply:
        *reply = x
    case *rpc.PutReply:
        *reply = *x
    default:
        reply.Err = rpc.ErrMaybe
    }
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	// Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

// StartKVServer() and MakeRSM() must return quickly, so they should
// start goroutines for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(rsm.Op{})
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})

	kv := &KVServer{
		me: me,
		db: make(map[string]kvEntry),
	}


	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	// You may need initialization code here.
	return []tester.IService{kv, kv.rsm.Raft()}
}

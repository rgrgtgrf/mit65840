package shardgrp

import (
	"bytes"
	"sync"
	"sync/atomic"

	"6.5840/kvraft1/rsm"
	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

// -------------------- data model --------------------

type kvEntry struct {
	Value   string
	Version rpc.Tversion
}

type lastPut struct {
	Seq   int64
	Reply rpc.PutReply
}

type lastGet struct {
	Seq   int64
	Reply rpc.GetReply
}

// Freeze/Install payload: must include KV + dedup tables for linearizability under retries.
type shardPayload struct {
	KV      map[string]kvEntry
	LastPut map[int64]lastPut
	LastGet map[int64]lastGet
}

type shardState struct {
	Owned   bool
	Frozen  bool
	SeenNum shardcfg.Tnum

	KV map[string]kvEntry

	// at-most-once tables (migrated + snapshotted)
	LastPut map[int64]lastPut
	LastGet map[int64]lastGet

	// Freeze idempotence cache: labgob encoded shardPayload
	FrozenState []byte
}

type persistState struct {
	Shards [shardcfg.NShards]shardState
}

// -------------------- server --------------------

type KVServer struct {
	me   int
	dead int32
	rsm  *rsm.RSM
	gid  tester.Tgid

	mu     sync.Mutex
	shards [shardcfg.NShards]shardState
}

func (kv *KVServer) initState() {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for i := 0; i < shardcfg.NShards; i++ {
		kv.shards[i] = shardState{
			Owned:       false,
			Frozen:      false,
			SeenNum:     0,
			KV:          nil,
			LastPut:     nil,
			LastGet:     nil,
			FrozenState: nil,
		}
	}

	// First shard group owns all shards initially.
	if kv.gid == shardcfg.Gid1 {
		for i := 0; i < shardcfg.NShards; i++ {
			kv.shards[i].Owned = true
			kv.shards[i].KV = make(map[string]kvEntry)
			kv.shards[i].LastPut = make(map[int64]lastPut)
			kv.shards[i].LastGet = make(map[int64]lastGet)
		}
	}
}

// -------------------- RSM callbacks --------------------

func (kv *KVServer) DoOp(req any) any {
	switch x := req.(type) {
	case rpc.GetArgs:
		return kv.applyGet(x)
	case rpc.PutArgs:
		return kv.applyPut(x)
	case shardrpc.FreezeShardArgs:
		return kv.applyFreeze(x)
	case shardrpc.InstallShardArgs:
		return kv.applyInstall(x)
	case shardrpc.DeleteShardArgs:
		return kv.applyDelete(x)
	default:
		return rpc.GetReply{Err: rpc.ErrMaybe}
	}
}

func (kv *KVServer) Snapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	var ps persistState
	for i := 0; i < shardcfg.NShards; i++ {
		src := kv.shards[i]
		ps.Shards[i] = shardState{
			Owned:       src.Owned,
			Frozen:      src.Frozen,
			SeenNum:     src.SeenNum,
			KV:          deepCopyKV(src.KV),
			LastPut:     deepCopyLastPut(src.LastPut),
			LastGet:     deepCopyLastGet(src.LastGet),
			FrozenState: deepCopyBytes(src.FrozenState),
		}
	}

	var buf bytes.Buffer
	enc := labgob.NewEncoder(&buf)
	_ = enc.Encode(ps)
	return buf.Bytes()
}

func (kv *KVServer) Restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistState
	dec := labgob.NewDecoder(bytes.NewBuffer(data))
	if dec.Decode(&ps) != nil {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	for i := 0; i < shardcfg.NShards; i++ {
		kv.shards[i] = ps.Shards[i]
		// keep nil maps as nil (space saving); allocate lazily when needed
	}
}

// -------------------- apply helpers --------------------

func (kv *KVServer) applyGet(args rpc.GetArgs) rpc.GetReply {
	sh := int(shardcfg.Key2Shard(args.Key))

	kv.mu.Lock()
	defer kv.mu.Unlock()

	st := &kv.shards[sh]
	if !st.Owned {
		return rpc.GetReply{Err: rpc.ErrWrongGroup}
	}

	cid, seq := args.ClientId, args.Seq
	if st.LastGet != nil {
		if rec, hit := st.LastGet[cid]; hit && seq == rec.Seq {
			return rec.Reply
		}
	}

	// during migration, reject new reads (but duplicates already handled above)
	if st.Frozen {
		return rpc.GetReply{Err: rpc.ErrWrongGroup}
	}

	if st.KV == nil {
		st.KV = make(map[string]kvEntry)
	}

	ent, ok := st.KV[args.Key]
	var reply rpc.GetReply
	if !ok {
		reply = rpc.GetReply{Err: rpc.ErrNoKey, Value: "", Version: 0}
	} else {
		reply = rpc.GetReply{Err: rpc.OK, Value: ent.Value, Version: ent.Version}
	}

	if st.LastGet == nil {
		st.LastGet = make(map[int64]lastGet)
	}
	st.LastGet[cid] = lastGet{Seq: seq, Reply: reply}
	return reply
}

func (kv *KVServer) applyPut(args rpc.PutArgs) rpc.PutReply {
	sh := int(shardcfg.Key2Shard(args.Key))

	kv.mu.Lock()
	defer kv.mu.Unlock()

	st := &kv.shards[sh]
	if !st.Owned {
		return rpc.PutReply{Err: rpc.ErrWrongGroup}
	}

	cid, seq := args.ClientId, args.Seq
	if st.LastPut != nil {
		if rec, hit := st.LastPut[cid]; hit && seq == rec.Seq {
			return rec.Reply
		}
	}

	// migration fencing: reject new writes (but duplicates already handled above)
	if st.Frozen {
		return rpc.PutReply{Err: rpc.ErrWrongGroup}
	}

	if st.KV == nil {
		st.KV = make(map[string]kvEntry)
	}

	cur, ok := st.KV[args.Key]
	curVer := rpc.Tversion(0)
	if ok {
		curVer = cur.Version
	}
	if curVer != args.Version {
		reply := rpc.PutReply{Err: rpc.ErrVersion}
		if st.LastPut == nil {
			st.LastPut = make(map[int64]lastPut)
		}
		st.LastPut[cid] = lastPut{Seq: seq, Reply: reply}
		return reply
	}

	st.KV[args.Key] = kvEntry{Value: args.Value, Version: curVer + 1}

	reply := rpc.PutReply{Err: rpc.OK}
	if st.LastPut == nil {
		st.LastPut = make(map[int64]lastPut)
	}
	st.LastPut[cid] = lastPut{Seq: seq, Reply: reply}
	return reply
}

func (kv *KVServer) applyFreeze(args shardrpc.FreezeShardArgs) shardrpc.FreezeShardReply {
	sh := int(args.Shard)

	kv.mu.Lock()
	defer kv.mu.Unlock()

	st := &kv.shards[sh]

	// old num -> caller too old
	if args.Num < st.SeenNum {
		return shardrpc.FreezeShardReply{Err: rpc.ErrWrongGroup, State: nil}
	}

	// idempotent: same num must return same FrozenState
	if args.Num == st.SeenNum {
		if st.FrozenState != nil {
			st.Frozen = true
			return shardrpc.FreezeShardReply{Err: rpc.OK, State: st.FrozenState}
		}
		return shardrpc.FreezeShardReply{Err: rpc.ErrWrongGroup, State: nil}
	}

	// args.Num > st.SeenNum
	if !st.Owned {
		return shardrpc.FreezeShardReply{Err: rpc.ErrWrongGroup, State: nil}
	}

	// ensure maps exist for encoding
	if st.KV == nil {
		st.KV = make(map[string]kvEntry)
	}
	if st.LastPut == nil {
		st.LastPut = make(map[int64]lastPut)
	}
	if st.LastGet == nil {
		st.LastGet = make(map[int64]lastGet)
	}

	// ✅ encode first (must capture pre-freeze data)
	payload := shardPayload{
		KV:      st.KV,
		LastPut: st.LastPut,
		LastGet: st.LastGet,
	}
	st.FrozenState = encodePayload(payload)

	// fencing + freeze
	st.SeenNum = args.Num
	st.Frozen = true

	// ✅ free big KV memory to reduce space; keep dedup maps (usually small)
	st.KV = nil

	return shardrpc.FreezeShardReply{Err: rpc.OK, State: st.FrozenState}
}

func (kv *KVServer) applyInstall(args shardrpc.InstallShardArgs) shardrpc.InstallShardReply {
	sh := int(args.Shard)

	kv.mu.Lock()
	defer kv.mu.Unlock()

	st := &kv.shards[sh]

	// idempotent
	if args.Num <= st.SeenNum {
		// if we're already at same/newer config, OK
		// (even if not owned, it means a newer config already decided)
		return shardrpc.InstallShardReply{Err: rpc.OK}
	}

	st.SeenNum = args.Num

	var payload shardPayload
	if len(args.State) > 0 {
		_ = decodePayload(args.State, &payload)
	}
	if payload.KV == nil {
		payload.KV = make(map[string]kvEntry)
	}
	if payload.LastPut == nil {
		payload.LastPut = make(map[int64]lastPut)
	}
	if payload.LastGet == nil {
		payload.LastGet = make(map[int64]lastGet)
	}

	st.KV = payload.KV
	st.LastPut = payload.LastPut
	st.LastGet = payload.LastGet

	st.Owned = true
	st.Frozen = false
	st.FrozenState = nil

	return shardrpc.InstallShardReply{Err: rpc.OK}
}

func (kv *KVServer) applyDelete(args shardrpc.DeleteShardArgs) shardrpc.DeleteShardReply {
	sh := int(args.Shard)

	kv.mu.Lock()
	defer kv.mu.Unlock()

	st := &kv.shards[sh]

	// idempotent / fencing
	if args.Num < st.SeenNum {
		return shardrpc.DeleteShardReply{Err: rpc.OK}
	}
	if args.Num > st.SeenNum {
		st.SeenNum = args.Num
	}

	// no longer own shard
	st.Owned = false
	st.Frozen = false

	// release memory
	st.KV = nil
	st.LastPut = nil
	st.LastGet = nil
	st.FrozenState = nil

	return shardrpc.DeleteShardReply{Err: rpc.OK}
}

// -------------------- RPC handlers (go through RSM) --------------------

func (kv *KVServer) submit(req any) any {
	err, res := kv.rsm.Submit(req)
	if err != rpc.OK || res == nil {
		switch req.(type) {
		case rpc.GetArgs:
			return rpc.GetReply{Err: err}
		case rpc.PutArgs:
			return rpc.PutReply{Err: err}
		case shardrpc.FreezeShardArgs:
			return shardrpc.FreezeShardReply{Err: err}
		case shardrpc.InstallShardArgs:
			return shardrpc.InstallShardReply{Err: err}
		case shardrpc.DeleteShardArgs:
			return shardrpc.DeleteShardReply{Err: err}
		default:
			return rpc.GetReply{Err: err}
		}
	}
	return res
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	res := kv.submit(*args)
	*reply = res.(rpc.GetReply)
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	res := kv.submit(*args)
	*reply = res.(rpc.PutReply)
}

func (kv *KVServer) FreezeShard(args *shardrpc.FreezeShardArgs, reply *shardrpc.FreezeShardReply) {
	res := kv.submit(*args)
	*reply = res.(shardrpc.FreezeShardReply)
}

func (kv *KVServer) InstallShard(args *shardrpc.InstallShardArgs, reply *shardrpc.InstallShardReply) {
	res := kv.submit(*args)
	*reply = res.(shardrpc.InstallShardReply)
}

func (kv *KVServer) DeleteShard(args *shardrpc.DeleteShardArgs, reply *shardrpc.DeleteShardReply) {
	res := kv.submit(*args)
	*reply = res.(shardrpc.DeleteShardReply)
}

// -------------------- lifecycle --------------------

func (kv *KVServer) Kill() { atomic.StoreInt32(&kv.dead, 1) }
func (kv *KVServer) killed() bool {
	return atomic.LoadInt32(&kv.dead) == 1
}

func StartServerShardGrp(servers []*labrpc.ClientEnd, gid tester.Tgid, me int, persister *tester.Persister, maxraftstate int) []tester.IService {
	labgob.Register(rpc.PutArgs{})
	labgob.Register(rpc.GetArgs{})
	labgob.Register(shardrpc.FreezeShardArgs{})
	labgob.Register(shardrpc.InstallShardArgs{})
	labgob.Register(shardrpc.DeleteShardArgs{})
	labgob.Register(rsm.Op{})

	labgob.Register(kvEntry{})
	labgob.Register(lastPut{})
	labgob.Register(lastGet{})
	labgob.Register(shardPayload{})
	labgob.Register(persistState{})
	labgob.Register(shardState{})

	kv := &KVServer{gid: gid, me: me}
	kv.initState()
	kv.rsm = rsm.MakeRSM(servers, me, persister, maxraftstate, kv)
	return []tester.IService{kv, kv.rsm.Raft()}
}

// -------------------- helpers --------------------

func deepCopyKV(src map[string]kvEntry) map[string]kvEntry {
	if src == nil {
		return nil
	}
	dst := make(map[string]kvEntry, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func deepCopyLastPut(src map[int64]lastPut) map[int64]lastPut {
	if src == nil {
		return nil
	}
	dst := make(map[int64]lastPut, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func deepCopyLastGet(src map[int64]lastGet) map[int64]lastGet {
	if src == nil {
		return nil
	}
	dst := make(map[int64]lastGet, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func deepCopyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func encodePayload(p shardPayload) []byte {
	var buf bytes.Buffer
	enc := labgob.NewEncoder(&buf)
	_ = enc.Encode(p)
	return buf.Bytes()
}

func decodePayload(data []byte, out *shardPayload) error {
	dec := labgob.NewDecoder(bytes.NewBuffer(data))
	return dec.Decode(out)
}
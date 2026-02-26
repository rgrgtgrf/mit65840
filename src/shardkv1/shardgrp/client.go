package shardgrp

import (
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp/shardrpc"
	"6.5840/tester1"
)

const (
	callTimeout  = 250 * time.Millisecond
	badServerFor = 800 * time.Millisecond
)

type Clerk struct {
	clnt    *tester.Clnt
	servers []string
	leader  int

	deadUntil []time.Time
}

func MakeClerk(clnt *tester.Clnt, servers []string) *Clerk {
	return &Clerk{
		clnt:      clnt,
		servers:   servers,
		leader:    0,
		deadUntil: make([]time.Time, len(servers)),
	}
}

func (ck *Clerk) markBad(si int) {
	if si >= 0 && si < len(ck.deadUntil) {
		ck.deadUntil[si] = time.Now().Add(badServerFor)
	}
}

func retryableErr(e rpc.Err) bool {
	return e == rpc.ErrWrongLeader || e == rpc.ErrMaybe || e == ""
}

func (ck *Clerk) callWithTimeout(si int, method string, args any, reply any) bool {
	done := make(chan bool, 1)
	go func() {
		done <- ck.clnt.Call(ck.servers[si], method, args, reply)
	}()

	select {
	case ok := <-done:
		if !ok {
			ck.markBad(si)
		}
		return ok
	case <-time.After(callTimeout):
		ck.markBad(si)
		return false
	}
}

func (ck *Clerk) forEachServer(try func(si int) (done bool)) {
	n := len(ck.servers)
	if n == 0 {
		return
	}

	for pass := 0; pass < 2; pass++ {
		now := time.Now()
		anyTried := false

		for off := 0; off < n; off++ {
			si := (ck.leader + off) % n
			if pass == 0 && now.Before(ck.deadUntil[si]) {
				continue
			}
			anyTried = true
			if try(si) {
				return
			}
		}

		if anyTried {
			return
		}
	}
}

// ✅ 关键：Get/Put 直接用上层传进来的 args（带 ClientId/Seq），不要重建
func (ck *Clerk) Get(args *rpc.GetArgs) (string, rpc.Tversion, rpc.Err) {
	if len(ck.servers) == 0 {
		return "", 0, rpc.ErrMaybe
	}

	var (
		val string
		ver rpc.Tversion
		err rpc.Err = rpc.ErrMaybe
	)

	ck.forEachServer(func(si int) bool {
		var reply rpc.GetReply
		ok := ck.callWithTimeout(si, "KVServer.Get", args, &reply)
		if !ok {
			return false
		}
		switch reply.Err {
		case rpc.OK, rpc.ErrNoKey, rpc.ErrWrongGroup, rpc.ErrVersion:
			ck.leader = si
			val, ver, err = reply.Value, reply.Version, reply.Err
			return true
		default:
			if retryableErr(reply.Err) {
				return false
			}
			return false
		}
	})

	return val, ver, err
}

func (ck *Clerk) Put(args *rpc.PutArgs) rpc.Err {
	if len(ck.servers) == 0 {
		return rpc.ErrMaybe
	}

	var err rpc.Err = rpc.ErrMaybe

	ck.forEachServer(func(si int) bool {
		var reply rpc.PutReply
		ok := ck.callWithTimeout(si, "KVServer.Put", args, &reply)
		if !ok {
			return false
		}
		switch reply.Err {
		case rpc.OK, rpc.ErrWrongGroup, rpc.ErrVersion:
			ck.leader = si
			err = reply.Err
			return true
		default:
			if retryableErr(reply.Err) {
				return false
			}
			return false
		}
	})

	return err
}

func (ck *Clerk) FreezeShard(s shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	args := shardrpc.FreezeShardArgs{Shard: s, Num: num}
	if len(ck.servers) == 0 {
		return nil, rpc.ErrMaybe
	}

	var (
		st  []byte
		err rpc.Err = rpc.ErrMaybe
	)

	ck.forEachServer(func(si int) bool {
		var reply shardrpc.FreezeShardReply
		ok := ck.callWithTimeout(si, "KVServer.FreezeShard", &args, &reply)
		if !ok {
			return false
		}

		switch reply.Err {
		case rpc.OK:
			ck.leader = si
			if reply.State == nil {
				reply.State = []byte{}
			}
			st, err = reply.State, rpc.OK
			return true
		case rpc.ErrWrongGroup:
			ck.leader = si
			st, err = nil, rpc.ErrWrongGroup
			return true
		default:
			if retryableErr(reply.Err) {
				return false
			}
			return false
		}
	})

	return st, err
}

func (ck *Clerk) InstallShard(s shardcfg.Tshid, state []byte, num shardcfg.Tnum) rpc.Err {
	args := shardrpc.InstallShardArgs{Shard: s, State: state, Num: num}
	if len(ck.servers) == 0 {
		return rpc.ErrMaybe
	}

	var err rpc.Err = rpc.ErrMaybe
	ck.forEachServer(func(si int) bool {
		var reply shardrpc.InstallShardReply
		ok := ck.callWithTimeout(si, "KVServer.InstallShard", &args, &reply)
		if !ok {
			return false
		}
		switch reply.Err {
		case rpc.OK, rpc.ErrWrongGroup:
			ck.leader = si
			err = reply.Err
			return true
		default:
			if retryableErr(reply.Err) {
				return false
			}
			return false
		}
	})
	return err
}

func (ck *Clerk) DeleteShard(s shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	args := shardrpc.DeleteShardArgs{Shard: s, Num: num}
	if len(ck.servers) == 0 {
		return rpc.ErrMaybe
	}

	var err rpc.Err = rpc.ErrMaybe
	ck.forEachServer(func(si int) bool {
		var reply shardrpc.DeleteShardReply
		ok := ck.callWithTimeout(si, "KVServer.DeleteShard", &args, &reply)
		if !ok {
			return false
		}
		switch reply.Err {
		case rpc.OK, rpc.ErrWrongGroup:
			ck.leader = si
			err = reply.Err
			return true
		default:
			if retryableErr(reply.Err) {
				return false
			}
			return false
		}
	})
	return err
}
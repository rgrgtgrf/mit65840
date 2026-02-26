package shardkv

import (
	"crypto/rand"
	"encoding/binary"
	"sync/atomic"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardctrler"
	"6.5840/shardkv1/shardgrp"
	"6.5840/tester1"
)

type Clerk struct {
	clnt *tester.Clnt
	sck  *shardctrler.ShardCtrler

	cfg *shardcfg.ShardConfig

	grpCk   map[tester.Tgid]*shardgrp.Clerk
	grpSrvs map[tester.Tgid][]string

	cid int64
	seq int64
}

func MakeClerk(clnt *tester.Clnt, sck *shardctrler.ShardCtrler) kvtest.IKVClerk {
	ck := &Clerk{
		clnt:    clnt,
		sck:     sck,
		grpCk:   make(map[tester.Tgid]*shardgrp.Clerk),
		grpSrvs: make(map[tester.Tgid][]string),
		cid:     nrand62(),
		seq:     0,
	}
	ck.cfg = ck.sck.Query()
	return ck
}

func (ck *Clerk) nextSeq() int64 {
	return atomic.AddInt64(&ck.seq, 1)
}

func sameServers(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (ck *Clerk) refreshCfg() {
	ck.cfg = ck.sck.QueryLatest()
}

func (ck *Clerk) getGrpClerk(gid tester.Tgid, servers []string) *shardgrp.Clerk {
	old := ck.grpCk[gid]
	if old == nil || !sameServers(ck.grpSrvs[gid], servers) {
		ck.grpCk[gid] = shardgrp.MakeClerk(ck.clnt, servers)
		cp := make([]string, len(servers))
		copy(cp, servers)
		ck.grpSrvs[gid] = cp
	}
	return ck.grpCk[gid]
}

func retryableErr(e rpc.Err) bool {
	return e == rpc.ErrWrongLeader || e == rpc.ErrMaybe || e == ""
}

const roundSleepDur = 10 * time.Millisecond

func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// ✅ one logical op id
	args := rpc.GetArgs{Key: key, ClientId: ck.cid, Seq: ck.nextSeq()}

	for {
		if ck.cfg == nil {
			ck.refreshCfg()
		}

		sh := shardcfg.Key2Shard(key)
		gid, servers, ok := ck.cfg.GidServers(sh)
		if !ok || len(servers) == 0 {
			time.Sleep(roundSleepDur)
			ck.refreshCfg()
			continue
		}

		gck := ck.getGrpClerk(gid, servers)
		val, ver, err := gck.Get(&args)

		switch err {
		case rpc.OK, rpc.ErrNoKey, rpc.ErrVersion:
			return val, ver, err
		case rpc.ErrWrongGroup:
			ck.refreshCfg()
			continue
		default:
			if retryableErr(err) {
				ck.refreshCfg()
				time.Sleep(roundSleepDur)
				continue
			}
			time.Sleep(roundSleepDur)
		}
	}
}

func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	// ✅ one logical op id
	args := rpc.PutArgs{Key: key, Value: value, Version: version, ClientId: ck.cid, Seq: ck.nextSeq()}

	for {
		if ck.cfg == nil {
			ck.refreshCfg()
		}

		sh := shardcfg.Key2Shard(key)
		gid, servers, ok := ck.cfg.GidServers(sh)
		if !ok || len(servers) == 0 {
			time.Sleep(roundSleepDur)
			ck.refreshCfg()
			continue
		}

		gck := ck.getGrpClerk(gid, servers)
		err := gck.Put(&args)

		switch err {
		case rpc.OK, rpc.ErrVersion:
			return err
		case rpc.ErrWrongGroup:
			ck.refreshCfg()
			continue
		default:
			if retryableErr(err) {
				ck.refreshCfg()
				time.Sleep(roundSleepDur)
				continue
			}
			time.Sleep(roundSleepDur)
		}
	}
}

func nrand62() int64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	x := int64(binary.LittleEndian.Uint64(b[:]) & ((1 << 62) - 1))
	if x == 0 {
		x = 1
	}
	return x
}
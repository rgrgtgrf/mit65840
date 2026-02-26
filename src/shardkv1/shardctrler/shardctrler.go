package shardctrler

//
// Shardctrler with InitConfig, Query, and ChangeConfigTo methods
//

import (
	"sync/atomic"
	"time"

	kvsrv "6.5840/kvsrv1"
	kvtest "6.5840/kvtest1"
	rpc "6.5840/kvsrv1/rpc"
	"6.5840/shardkv1/shardcfg"
	"6.5840/shardkv1/shardgrp"
	tester "6.5840/tester1"
	"log"
    "os"
)

var dbgReconf = os.Getenv("SHARDKV_DEBUG") != ""

func dReconf(format string, a ...any) {
    if dbgReconf {
        log.Printf("[CTR] "+format, a...)
    }
}

func init() {
	if dbgReconf {
		log.SetFlags(log.Lmicroseconds | log.Lshortfile)
	}
}

const (
	curCfgKey  = "shardctrler/current"
	nextCfgKey = "shardctrler/next"
)

// ShardCtrler for the controller and kv clerk.
type ShardCtrler struct {
	clnt *tester.Clnt
	kvtest.IKVClerk

	killed int32 // set by Kill()

	// Your data here (none needed)
}

// Make a ShardCltler, which stores its state in a kvsrv.
func MakeShardCtrler(clnt *tester.Clnt) *ShardCtrler {
	sck := &ShardCtrler{clnt: clnt}
	srv := tester.ServerName(tester.GRP0, 0)
	sck.IKVClerk = kvsrv.MakeClerk(clnt, srv)
	return sck
}

func (sck *ShardCtrler) Kill() {
	atomic.StoreInt32(&sck.killed, 1)
}

func (sck *ShardCtrler) isKilled() bool {
	return atomic.LoadInt32(&sck.killed) == 1
}

// The tester calls InitController() before starting a new
// controller. In part A, this method doesn't need to do anything. In
// B and C, this method implements recovery.
func (sck *ShardCtrler) InitController() {
	for !sck.isKilled() {
		cur := sck.Query()
		next, _, ok := sck.readCfg(nextCfgKey)
		if !ok || next.Num <= cur.Num {
			return
		}
		if !sck.applyReconfig(cur, next) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		sck.commitNext(next)
	}
}

// Called once by the tester to supply the first configuration.
// Put it in kvsrv at version 0.
func (sck *ShardCtrler) InitConfig(cfg *shardcfg.ShardConfig) {
	cfgStr := cfg.String()

	// best-effort init current
	for !sck.isKilled() {
		err := sck.Put(curCfgKey, cfgStr, 0)
		if err == rpc.OK || err == rpc.ErrMaybe || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// best-effort init next = ""
	for !sck.isKilled() {
		err := sck.Put(nextCfgKey, "", 0)
		if err == rpc.OK || err == rpc.ErrMaybe || err == rpc.ErrVersion {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Called by the tester to ask the controller to change the
// configuration from the current one to new.
func (sck *ShardCtrler) ChangeConfigTo(new *shardcfg.ShardConfig) {
	newStr := new.String()

	for !sck.isKilled() {
		cur := sck.Query()
		if new.Num <= cur.Num {
			return
		}

		// If there is an unfinished reconfig (next.Num > cur.Num), help finish it first.
		nv, _, nok := sck.readCfg(nextCfgKey)
		if nok && nv.Num > cur.Num {
			if !sck.applyReconfig(cur, nv) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			sck.commitNext(nv)
			continue
		}

		// Must be based on latest current; if our Num doesn't match cur.Num+1, retry.
		if new.Num != cur.Num+1 {
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// Try to "post" next config using versioned Put as a lock (Part C).
		val, ver, err := sck.Get(nextCfgKey)
		if err != rpc.OK && err != rpc.ErrNoKey {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		// If stale next exists (<=cur.Num), try clear it.
		if err == rpc.OK && val != "" {
			old := shardcfg.FromString(val)
			if old != nil && old.Num > cur.Num {
				// someone else already posted; loop will handle above
				continue
			}
			_ = sck.putCAS(nextCfgKey, "", ver)
			continue
		}

		// No in-progress next: attempt CAS write of our next
		ok := sck.putCAS(nextCfgKey, newStr, ver)
		if !ok {
			// lost race; retry (might see someone's next next loop)
			time.Sleep(5 * time.Millisecond)
			continue
		}

		// Adopt whatever is in next (handles ErrMaybe + concurrent writers)
		next, _, ok2 := sck.readCfg(nextCfgKey)
		if !ok2 {
			time.Sleep(5 * time.Millisecond)
			continue
		}

		// Move shards and commit.
		if !sck.applyReconfig(cur, next) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		sck.commitNext(next)
		return
	}
}

// Return the current configuration
func (sck *ShardCtrler) Query() *shardcfg.ShardConfig {
	for !sck.isKilled() {
		s, _, err := sck.Get(curCfgKey)
		if err == rpc.OK && s != "" {
			if cfg := shardcfg.FromString(s); cfg != nil {
				return cfg
			}
		}
		if err == rpc.ErrNoKey {
			// Shouldn't happen after InitConfig, but keep it safe
			return shardcfg.MakeShardConfig()
		}
		time.Sleep(10 * time.Millisecond)
	}
	return shardcfg.MakeShardConfig()
}

// --- helpers ---

func (sck *ShardCtrler) readCfg(key string) (*shardcfg.ShardConfig, rpc.Tversion, bool) {
	s, ver, err := sck.Get(key)
	if err != rpc.OK || s == "" {
		return nil, ver, false
	}
	cfg := shardcfg.FromString(s)
	if cfg == nil {
		return nil, ver, false
	}
	return cfg, ver, true
}

// CAS Put: Put(key,val,expectVersion). Returns true if we believe it succeeded.
func (sck *ShardCtrler) putCAS(key, val string, expect rpc.Tversion) bool {
	err := sck.Put(key, val, expect)
	switch err {
	case rpc.OK:
		return true
	case rpc.ErrVersion:
		return false
	case rpc.ErrMaybe:
		// reply may be lost; read back to decide
		v, _, e2 := sck.Get(key)
		return e2 == rpc.OK && v == val
	default:
		return false
	}
}

// Move shards that differ between cur and next using:
// FreezeShard (src) -> InstallShard (dst) -> DeleteShard (src)
func (sck *ShardCtrler) applyReconfig(cur, next *shardcfg.ShardConfig) bool {
	dReconf("applyReconfig begin cur=%d next=%d", cur.Num, next.Num)

	for s := shardcfg.Tshid(0); s < shardcfg.NShards; s++ {
		srcG := cur.Shards[s]
		dstG := next.Shards[s]
		if srcG == dstG {
			continue
		}

		srcServers := cur.Groups[srcG]
		dstServers := next.Groups[dstG]
		if len(srcServers) == 0 || len(dstServers) == 0 {
			dReconf("BUG empty servers cur=%d next=%d shard=%d srcG=%d dstG=%d srcN=%d dstN=%d",
				cur.Num, next.Num, s, srcG, dstG, len(srcServers), len(dstServers))
			return false
		}

		srcCk := shardgrp.MakeClerk(sck.clnt, srcServers)
		dstCk := shardgrp.MakeClerk(sck.clnt, dstServers)

		t0 := time.Now()
		dReconf("MOVE start  num=%d shard=%d %d->%d", next.Num, s, srcG, dstG)

		state, ferr := sck.waitFreeze(srcCk, s, next.Num)
		dReconf("MOVE freeze num=%d shard=%d err=%v stateLen=%d cost=%v",
			next.Num, s, ferr, len(state), time.Since(t0))
		if ferr == rpc.ErrWrongGroup {
			dReconf("MOVE abort  num=%d shard=%d reason=freezeWrongGroup total=%v",
				next.Num, s, time.Since(t0))
			continue
		}

		t1 := time.Now()
		ierr := sck.waitInstall(dstCk, s, state, next.Num)
		dReconf("MOVE install num=%d shard=%d err=%v cost=%v", next.Num, s, ierr, time.Since(t1))
		if ierr == rpc.ErrWrongGroup {
			dReconf("MOVE abort  num=%d shard=%d reason=installWrongGroup total=%v",
				next.Num, s, time.Since(t0))
			return false
		}

		t2 := time.Now()
		derr := sck.waitDelete(srcCk, s, next.Num)
		dReconf("MOVE delete num=%d shard=%d err=%v cost=%v", next.Num, s, derr, time.Since(t2))

		dReconf("MOVE done   num=%d shard=%d total=%v", next.Num, s, time.Since(t0))
	}

	dReconf("applyReconfig done cur=%d next=%d", cur.Num, next.Num)
	return true
}

func (sck *ShardCtrler) waitFreeze(ck *shardgrp.Clerk, sh shardcfg.Tshid, num shardcfg.Tnum) ([]byte, rpc.Err) {
	tries := 0
	last := rpc.Err("INIT")

	for !sck.isKilled() {
		st, err := ck.FreezeShard(sh, num)

		if err == rpc.OK {
			if st == nil {
				// OK 表示 freeze 已完成；nil 视为“空 shard”
				st = []byte{}
			}
			if tries > 0 {
				dReconf("freeze success num=%d shard=%d tries=%d stateLen=%d", num, sh, tries, len(st))
			}
			return st, rpc.OK
		}

		if err == rpc.ErrWrongGroup {
			if tries > 0 {
				dReconf("freeze giveup WrongGroup num=%d shard=%d tries=%d", num, sh, tries)
			}
			return nil, rpc.ErrWrongGroup
		}

		// 其他错误：记录 err 变化 + 限频
		if err != last {
			dReconf("freeze err change num=%d shard=%d tries=%d %v->%v", num, sh, tries, last, err)
			last = err
		}
		tries++
		if tries%200 == 0 {
			dReconf("freeze spin num=%d shard=%d tries=%d lastErr=%v", num, sh, tries, err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	return nil, rpc.ErrMaybe
}

func (sck *ShardCtrler) waitInstall(ck *shardgrp.Clerk, sh shardcfg.Tshid, st []byte, num shardcfg.Tnum) rpc.Err {
	tries := 0
	last := rpc.Err("INIT")

	for !sck.isKilled() {
		err := ck.InstallShard(sh, st, num)

		if err == rpc.OK {
			if tries > 0 {
				dReconf("install success num=%d shard=%d tries=%d stateLen=%d", num, sh, tries, len(st))
			}
			return rpc.OK
		}
		if err == rpc.ErrWrongGroup {
			if tries > 0 {
				dReconf("install giveup WrongGroup num=%d shard=%d tries=%d", num, sh, tries)
			}
			return rpc.ErrWrongGroup
		}

		if err != last {
			dReconf("install err change num=%d shard=%d tries=%d %v->%v", num, sh, tries, last, err)
			last = err
		}
		tries++
		if tries%200 == 0 {
			dReconf("install spin num=%d shard=%d tries=%d lastErr=%v", num, sh, tries, err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	return rpc.ErrMaybe
}

func (sck *ShardCtrler) waitDelete(ck *shardgrp.Clerk, sh shardcfg.Tshid, num shardcfg.Tnum) rpc.Err {
	tries := 0
	last := rpc.Err("INIT")

	for !sck.isKilled() {
		err := ck.DeleteShard(sh, num)

		if err == rpc.OK {
			if tries > 0 {
				dReconf("delete success num=%d shard=%d tries=%d", num, sh, tries)
			}
			return rpc.OK
		}
		if err == rpc.ErrWrongGroup {
			if tries > 0 {
				dReconf("delete done WrongGroup num=%d shard=%d tries=%d", num, sh, tries)
			}
			// 视为已删/已不属于源组
			return rpc.ErrWrongGroup
		}

		if err != last {
			dReconf("delete err change num=%d shard=%d tries=%d %v->%v", num, sh, tries, last, err)
			last = err
		}
		tries++
		if tries%200 == 0 {
			dReconf("delete spin num=%d shard=%d tries=%d lastErr=%v", num, sh, tries, err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	return rpc.ErrMaybe
}

// After all shard moves complete: set current = next, then clear next (conditionally)
func (sck *ShardCtrler) commitNext(next *shardcfg.ShardConfig) {
	nextStr := next.String()

	// Commit current if not yet committed
	for !sck.isKilled() {
		curStr, curVer, err := sck.Get(curCfgKey)
		if err == rpc.OK && curStr != "" {
			cur := shardcfg.FromString(curStr)
			if cur != nil && cur.Num >= next.Num {
				break
			}
			if sck.putCAS(curCfgKey, nextStr, curVer) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Clear next only if it still equals nextStr (don't wipe a newer next)
	for !sck.isKilled() {
		val, ver, err := sck.Get(nextCfgKey)
		if err != rpc.OK || val != nextStr {
			return
		}
		if sck.putCAS(nextCfgKey, "", ver) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Return the best config for clients:
// if a reconfig is in progress (next.Num > cur.Num), return next;
// else return cur.
func (sck *ShardCtrler) QueryLatest() *shardcfg.ShardConfig {
	for !sck.isKilled() {
		cur := sck.Query() // 保持原语义：只读 curCfgKey

		next, _, ok := sck.readCfg(nextCfgKey)
		if ok && next.Num > cur.Num {
			return next
		}
		return cur
	}
	return shardcfg.MakeShardConfig()
}
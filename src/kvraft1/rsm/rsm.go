package rsm

import (
	"sync"
	"sync/atomic"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/labgob"
	"6.5840/labrpc"
	raft "6.5840/raft1"
	"6.5840/raftapi"
	"6.5840/tester1"
	"fmt"
)

var useRaftStateMachine bool // to plug in another raft besided raft1


type Op struct {
    Id   int64
    Term int
    Req  any
}

type applyResult struct {
    id   int64
    term int
    val  any
    ok   bool
}


// A server (i.e., ../server.go) that wants to replicate itself calls
// MakeRSM and must implement the StateMachine interface.  This
// interface allows the rsm package to interact with the server for
// server-specific operations: the server must implement DoOp to
// execute an operation (e.g., a Get or Put request), and
// Snapshot/Restore to snapshot and restore the server's state.
type StateMachine interface {
	DoOp(any) any
	Snapshot() []byte
	Restore([]byte)
}

// type applyResult struct {
// 	id  int64
// 	val any
// 	ok  bool // true=成功apply到该op；false=该index被快照覆盖/作废
// }

type waiter struct {
	id   int64
	term int
	ch   chan applyResult
}

type RSM struct {
	mu           sync.Mutex
	me           int
	rf           raftapi.Raft
	applyCh      chan raftapi.ApplyMsg
	maxraftstate int // snapshot if log grows this big
	sm           StateMachine
	// Your definitions here.

	nextOpId int64
	pending  map[int]waiter // logIndex -> waiter

	applied  map[int]applyResult
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
//
// me is the index of the current server in servers[].
//
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// The RSM should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
//
// MakeRSM() must return quickly, so it should start goroutines for
// any long-running work.
func MakeRSM(servers []*labrpc.ClientEnd, me int, persister *tester.Persister, maxraftstate int, sm StateMachine) *RSM {
	labgob.Register(Op{})

	labgob.Register(rpc.GetArgs{})
    labgob.Register(rpc.PutArgs{})

	rsm := &RSM{
		me:           me,
		maxraftstate: maxraftstate,
		applyCh: make(chan raftapi.ApplyMsg, 1000),
		sm:           sm,
		pending:      make(map[int]waiter),
		applied:      make(map[int]applyResult),
	}

	if !useRaftStateMachine {
		rsm.rf = raft.Make(servers, me, persister, rsm.applyCh)
	}

	// Restore from existing snapshot at startup (Raft may not push it via applyCh on boot).
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		rsm.sm.Restore(snap)
	}

	go rsm.applier()
	return rsm
}

func (rsm *RSM) Raft() raftapi.Raft {
	return rsm.rf
}


// Submit a command to Raft, and wait for it to be committed.  It
// should return ErrWrongLeader if client should find new leader and
// try again.
func (rsm *RSM) Submit(req any) (rpc.Err, any) {
	term0, isLeader0 := rsm.rf.GetState()
	if !isLeader0 {
		return rpc.ErrWrongLeader, nil
	}

	op := Op{
		Id:   atomic.AddInt64(&rsm.nextOpId, 1),
		Term: term0,
		Req:  req,
	}

	index, term, isLeader := rsm.rf.Start(op)
	if !isLeader || term != term0 {
		return rpc.ErrWrongLeader, nil
	}

	ch := make(chan applyResult, 1)

	rsm.mu.Lock()
	// 处理“applier 先到”的竞态：单节点很容易发生
	if res, ok := rsm.applied[index]; ok {
		delete(rsm.applied, index)
		rsm.mu.Unlock()
		if !res.ok || res.id != op.Id || res.term != op.Term {
			return rpc.ErrWrongLeader, nil
		}
		return rpc.OK, res.val
	}

	if old, ok := rsm.pending[index]; ok {
		// 这理论上不该发生；保守处理
		delete(rsm.pending, index)
		select { case old.ch <- applyResult{id: old.id, term: old.term, ok: false}: default: }
	}

	rsm.pending[index] = waiter{id: op.Id, term: op.Term, ch: ch}
	rsm.mu.Unlock()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case res := <-ch:
			if !res.ok || res.id != op.Id || res.term != op.Term {
				return rpc.ErrWrongLeader, nil
			}
			return rpc.OK, res.val

		case <-ticker.C:
			// 只有当 leadership/term 变化时才放弃等待
			tn, isLn := rsm.rf.GetState()
			if !isLn || tn != term0 {
				rsm.mu.Lock()
				if w, ok := rsm.pending[index]; ok && w.id == op.Id && w.term == op.Term {
					delete(rsm.pending, index)
				}
				rsm.mu.Unlock()
				return rpc.ErrWrongLeader, nil
			}
		}
	}
}

func (rsm *RSM) applier() {
	for msg := range rsm.applyCh {
		if msg.SnapshotValid {
			rsm.sm.Restore(msg.Snapshot)
			rsm.mu.Lock()
			for idx, w := range rsm.pending {
				if idx <= msg.SnapshotIndex {
					delete(rsm.pending, idx)
					select { case w.ch <- applyResult{id: w.id, term: w.term, ok: false}: default: }
				}
			}
			for idx := range rsm.applied {
				if idx <= msg.SnapshotIndex {
					delete(rsm.applied, idx)
				}
			}
			rsm.mu.Unlock()
			continue
		}

		if !msg.CommandValid {
			continue
		}

		// Decode Op (defensive: handle Op or *Op).
		var op Op
		switch x := msg.Command.(type) {
		case Op:
			op = x
		case *Op:
			op = *x
		default:
			fmt.Printf("[RSM %d] unknown cmd type %T idx=%d\n", rsm.me, msg.Command, msg.CommandIndex)
			continue
		}

		// Apply to the service state machine.
		val := rsm.sm.DoOp(op.Req)

		rsm.mu.Lock()
		w, exists := rsm.pending[msg.CommandIndex]
		if exists {
			delete(rsm.pending, msg.CommandIndex)
			rsm.mu.Unlock()

			matched := (w.id == op.Id && w.term == op.Term)

			select {
			case w.ch <- applyResult{id: op.Id, term: op.Term, val: val, ok: matched}:
			default:
			}
		} else {
			rsm.applied[msg.CommandIndex] = applyResult{id: op.Id, term: op.Term, val: val, ok: true}
			rsm.mu.Unlock()
		}

		if rsm.maxraftstate != -1 && rsm.rf.PersistBytes() > rsm.maxraftstate {
			snap := rsm.sm.Snapshot()
			rsm.rf.Snapshot(msg.CommandIndex, snap)
		}
	}
}
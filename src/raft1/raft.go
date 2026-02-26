package raft

// The file raftapi/raft.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// Make() creates a new raft peer that implements the raft interface.

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
	"log"
)

type State int

const (
    Follower State = iota
    Candidate
    Leader
)

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int
    votedFor    int // -1 means none
    state       State

	electionDeadline time.Time
    heartbeatInterval time.Duration

	rng *rand.Rand

	// 3B
	log         []LogEntry
	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int

	applyCh   chan raftapi.ApplyMsg
	applyCond *sync.Cond

	// 3D snapshot
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	pendingSnap        bool
	pendingSnapData    []byte
	pendingSnapIndex   int
	pendingSnapTerm    int
}

func (rf *Raft) resetElectionTimerLocked() {
    // election timeout: 300~500ms
    timeout := time.Duration(300+rf.rng.Intn(200)) * time.Millisecond
    rf.electionDeadline = time.Now().Add(timeout)
}

func (rf *Raft) becomeFollowerLocked(term int) {
	changed := false

	if rf.currentTerm != term {
		rf.currentTerm = term
		changed = true
	}
	if rf.votedFor != -1 {
		rf.votedFor = -1
		changed = true
	}

	rf.state = Follower
	rf.resetElectionTimerLocked()

	if changed {
		rf.persist()
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = Leader

	n := len(rf.peers)
	rf.nextIndex = make([]int, n)
	rf.matchIndex = make([]int, n)

	lastIdx := rf.lastIndexLocked()
	for i := 0; i < n; i++ {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = rf.lastIncludedIndex
	}
	rf.matchIndex[rf.me] = lastIdx
}

func (rf *Raft) lastIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) sliceIndexLocked(logicalIndex int) int {
	return logicalIndex - rf.lastIncludedIndex
}

func (rf *Raft) termAtLocked(logicalIndex int) int {
	if logicalIndex == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	si := rf.sliceIndexLocked(logicalIndex)
	if si < 0 || si >= len(rf.log) {
		return -1
	}
	return rf.log[si].Term
}

func (rf *Raft) lastLogInfoLocked() (idx int, term int) {
	idx = rf.lastIndexLocked()
	term = rf.termAtLocked(idx)
	return
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	// var term int
	// var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
    defer rf.mu.Unlock()
	
	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persistStateAndSnapshot(snapshot []byte) {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	_ = e.Encode(rf.currentTerm)
	_ = e.Encode(rf.votedFor)
	_ = e.Encode(rf.lastIncludedIndex)
	_ = e.Encode(rf.lastIncludedTerm)
	_ = e.Encode(rf.log)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, snapshot)
}

func (rf *Raft) persist() {
	// 默认保存当前内存中的 snapshot（可能为 nil）
	rf.persistStateAndSnapshot(rf.snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 {
		// bootstrap
		rf.currentTerm = 0
		rf.votedFor = -1
		rf.lastIncludedIndex = 0
		rf.lastIncludedTerm = 0
		rf.log = []LogEntry{{Term: 0}}
		rf.state = Follower
		return
	}

	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)

	var term int
	var vote int
	var lastIdx int
	var lastTerm int
	var log []LogEntry

	if d.Decode(&term) != nil ||
		d.Decode(&vote) != nil ||
		d.Decode(&lastIdx) != nil ||
		d.Decode(&lastTerm) != nil ||
		d.Decode(&log) != nil {
		return
	}

	rf.currentTerm = term
	rf.votedFor = vote
	rf.lastIncludedIndex = lastIdx
	rf.lastIncludedTerm = lastTerm

	// log[0] 永远是 dummy，代表 lastIncludedIndex 的占位
	if log == nil || len(log) == 0 {
		rf.log = []LogEntry{{Term: rf.lastIncludedTerm}}
	} else {
		rf.log = log
		// 防御：确保 dummy term 一致
		rf.log[0].Term = rf.lastIncludedTerm
	}

	// 重启后身份不持久化，统一从 follower 开始
	rf.state = Follower
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
// func (rf *Raft) Snapshot(index int, snapshot []byte) {
// 	// Your code here (3D).

// }


// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
    CandidateId  int
    LastLogIndex int
    LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
    VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
    defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
    reply.VoteGranted = false

	if args.Term < rf.currentTerm {
        return
    }

    if args.Term > rf.currentTerm {
        rf.becomeFollowerLocked(args.Term)
    }

	myLastIdx, myLastTerm := rf.lastLogInfoLocked()
    upToDate := (args.LastLogTerm > myLastTerm) ||
        (args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

    canVote := (rf.votedFor == -1 || rf.votedFor == args.CandidateId)

    if canVote && upToDate {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
		rf.persist()
	}
    reply.Term = rf.currentTerm
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1) term 检查
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	reply.Term = rf.currentTerm

	// 承认 leader，刷新选举计时器
	rf.state = Follower
	rf.resetElectionTimerLocked()

	// 2) 过期快照：用 lastIncludedIndex 判断更稳
	if args.LastIncludedIndex <= rf.lastIncludedIndex || args.LastIncludedIndex <= rf.lastApplied {
		return
	}

	// 3) 重建 log：若本地在该 index 处 term 匹配，则保留后缀，否则丢弃全部
	newLog := []LogEntry{{Term: args.LastIncludedTerm}} // dummy = lastIncludedIndex
	if args.LastIncludedIndex <= rf.lastIndexLocked() &&
		rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {

		cut := rf.sliceIndexLocked(args.LastIncludedIndex)
		if cut+1 < len(rf.log) {
			newLog = append(newLog, rf.log[cut+1:]...)
		}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.log = newLog

	// 4) commitIndex / lastApplied 不变量（单调 + clamp）
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	if rf.commitIndex > rf.lastIndexLocked() {
		rf.commitIndex = rf.lastIndexLocked()
	}
	// 注意：这里不要强行把 lastApplied 拉到 snapshotIndex，
	// 因为 snapshot ApplyMsg 还没送给 service。交给 applier 统一送并更新。
	if rf.lastApplied > rf.commitIndex {
		rf.lastApplied = rf.commitIndex
	}

	// 5) 持久化 snapshot
	rf.snapshot = append([]byte(nil), args.Data...)
	rf.persistStateAndSnapshot(rf.snapshot)

	// 6) 让 applier 来发送 SnapshotValid（避免与普通 ApplyMsg 乱序）
	rf.pendingSnap = true
	rf.pendingSnapData = append([]byte(nil), args.Data...)
	rf.pendingSnapIndex = args.LastIncludedIndex
	rf.pendingSnapTerm = args.LastIncludedTerm

	// 唤醒 applier
	rf.applyCond.Broadcast()
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 只能对已经包含在 log 的 index 做快照；且必须向前推进
	if index <= rf.lastIncludedIndex {
		return
	}
	if index > rf.commitIndex {
		// service 理论上只会对已提交/已应用做 snapshot；这里防御一下
		return
	}
	if index > rf.lastIndexLocked() {
		return
	}

	term := rf.termAtLocked(index)

	// 截断：保留 index+1 ... last 的后缀
	cut := rf.sliceIndexLocked(index) // index 对应在 rf.log 的位置
	newLog := make([]LogEntry, 0, rf.lastIndexLocked()-index+1)
	newLog = append(newLog, LogEntry{Term: term})
	if cut+1 < len(rf.log) {
		newLog = append(newLog, rf.log[cut+1:]...)
	}

	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.log = newLog

	// 已经被快照覆盖的，lastApplied 至少推进到 snapshot index
	if rf.lastApplied < rf.lastIncludedIndex {
		rf.lastApplied = rf.lastIncludedIndex
	}
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}

	rf.snapshot = append([]byte(nil), snapshot...)
	rf.persistStateAndSnapshot(rf.snapshot)
}

func (rf *Raft) startElection() {
    rf.mu.Lock()

	// 二次校验：可能刚收到心跳/刚变leader/deadline已被刷新
    if rf.state == Leader || time.Now().Before(rf.electionDeadline) {
        rf.mu.Unlock()
        return
    }

    rf.state = Candidate
	rf.currentTerm++
	termStarted := rf.currentTerm
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()
	rf.persist()

    lastIdx, lastTerm := rf.lastLogInfoLocked()

    votes := 1
    nPeers := len(rf.peers)

    rf.mu.Unlock()

    for i := 0; i < nPeers; i++ {
        if i == rf.me { continue }

        go func(server int) {
            args := RequestVoteArgs{
                Term: termStarted, CandidateId: rf.me,
                LastLogIndex: lastIdx, LastLogTerm: lastTerm,
            }
            var reply RequestVoteReply
            ok := rf.sendRequestVote(server, &args, &reply)
            if !ok { return }

            rf.mu.Lock()
            defer rf.mu.Unlock()

            // 过期的回复直接丢掉
            if rf.state != Candidate || rf.currentTerm != termStarted {
                return
            }

            // 对方 term 更大：我退回 follower
            if reply.Term > rf.currentTerm {
                rf.becomeFollowerLocked(reply.Term)
                return
            }

            if reply.VoteGranted {
                votes++
                if votes*2 > nPeers && rf.state == Candidate && rf.currentTerm == termStarted {
                    rf.becomeLeaderLocked()
                    // 当选立刻发一次心跳（锁外发）
                    go rf.broadcastAppendEntries(termStarted)
                }
            }
        }(i)
    }
}


// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	term := rf.currentTerm
	if rf.state != Leader || rf.killed() {
		return -1, term, false
	}

	index := rf.lastIndexLocked() + 1 // log[0] 是 dummy，所以 len 就是新 entry 的 index
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	rf.persist()

	// leader 自己的进度
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	// 立刻异步复制（别在锁内发 RPC）
	go rf.broadcastAppendEntries(term)

	return index, term, true
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
	rf.mu.Lock()
	if rf.applyCond != nil {
		rf.applyCond.Broadcast()
	}
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
        st := rf.state
        now := time.Now()
        deadline := rf.electionDeadline
        hb := rf.heartbeatInterval
        term := rf.currentTerm
        rf.mu.Unlock()

        if st != Leader && now.After(deadline) {
            rf.startElection()
        }

		if st == Leader {
            rf.broadcastAppendEntries(term)
            time.Sleep(hb)
        } else {
			// pause for a random amount of time between 50 and 350
			// milliseconds.
			time.Sleep(10 * time.Millisecond)
        }
	}

}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// 可选的冲突提示（加速回退 nextIndex）
	ConflictTerm  int
	ConflictIndex int
}

// func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
// 	rf.mu.Lock()
// 	defer rf.mu.Unlock()

// 	reply.Term = rf.currentTerm
// 	reply.Success = false
// 	reply.ConflictTerm = -1
// 	reply.ConflictIndex = 1

// 	if args.Term < rf.currentTerm {
// 		return
// 	}

// 	if args.Term > rf.currentTerm {
// 		rf.becomeFollowerLocked(args.Term)
// 	}

// 	// 收到 leader（含日志/心跳）-> follower + 重置选举计时器
// 	rf.state = Follower
// 	rf.resetElectionTimerLocked()

// 	// 1) PrevLogIndex 是否存在
// 	lastIdx := len(rf.log) - 1
// 	if args.PrevLogIndex > lastIdx {
// 		reply.ConflictIndex = lastIdx + 1
// 		return
// 	}

// 	// 2) PrevLogTerm 是否匹配
// 	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
// 		// 找到冲突 term 的最早位置（用于 leader 快速回退）
// 		ct := rf.log[args.PrevLogIndex].Term
// 		reply.ConflictTerm = ct
// 		i := args.PrevLogIndex
// 		for i > 0 && rf.log[i-1].Term == ct {
// 			i--
// 		}
// 		reply.ConflictIndex = i
// 		return
// 	}

// 	// 3) 追加/覆盖 Entries（发生冲突就截断）
// 	logChanged := false
// 	insertAt := args.PrevLogIndex + 1
// 	i := 0
// 	for ; i < len(args.Entries); i++ {
// 		pos := insertAt + i
// 		if pos > len(rf.log)-1 {
// 			break
// 		}
// 		if rf.log[pos].Term != args.Entries[i].Term {
// 			// 冲突：截断后追加剩余
// 			rf.log = rf.log[:pos]
// 			logChanged = true
// 			break
// 		}
// 	}
// 	if i < len(args.Entries) {
// 		rf.log = append(rf.log, args.Entries[i:]...)
// 		logChanged = true
// 	}
// 	if logChanged {
// 		rf.persist()
// 	}

// 	// 4) 更新 commitIndex
// 	newCommit := args.LeaderCommit
// 	if newCommit > len(rf.log)-1 {
// 		newCommit = len(rf.log) - 1
// 	}
// 	if newCommit > rf.commitIndex {
// 		rf.commitIndex = newCommit
// 		rf.applyCond.Broadcast()
// 	}

// 	reply.Term = rf.currentTerm
// 	reply.Success = true
// }
var DebugRaft = true

func (rf *Raft) d(format string, a ...any) {
    if DebugRaft {
        log.Printf("[S%d T%d] "+format, append([]any{rf.me, rf.currentTerm}, a...)...)
    }
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	// rf.d("AE about to lock from=%d term=%d", args.LeaderId, args.Term)
	rf.mu.Lock()
	// rf.d("AE locked from=%d term=%d", args.LeaderId, args.Term)
	defer rf.mu.Unlock()

	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = rf.lastIncludedIndex + 1

	// 1) term 检查
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	// 到这里我方 term 已经是最新
	reply.Term = rf.currentTerm

	// 收到 leader -> follower + 重置选举计时器
	rf.state = Follower
	rf.resetElectionTimerLocked()

	// 0) PrevLogIndex 落在快照之前：leader 需要发快照
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}

	// 1) PrevLogIndex 是否存在
	lastIdx := rf.lastIndexLocked()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		return
	}

	// 2) PrevLogTerm 是否匹配
	if rf.termAtLocked(args.PrevLogIndex) != args.PrevLogTerm {
		ct := rf.termAtLocked(args.PrevLogIndex)
		reply.ConflictTerm = ct
		i := args.PrevLogIndex
		for i > rf.lastIncludedIndex && rf.termAtLocked(i-1) == ct {
			i--
		}
		reply.ConflictIndex = i
		return
	}

	// 3) 追加/覆盖 Entries（发生冲突就截断）
	logChanged := false
	insertAt := args.PrevLogIndex + 1 // 逻辑 index
	for j := 0; j < len(args.Entries); j++ {
		pos := insertAt + j // 逻辑 index

		// 如果 pos 已经超出当前 log，直接 append 剩余
		if pos > rf.lastIndexLocked() {
			si := rf.sliceIndexLocked(insertAt)
			_ = si
			rf.log = append(rf.log, args.Entries[j:]...)
			logChanged = true
			break
		}

		// 对应到 slice 下标
		si := rf.sliceIndexLocked(pos)
		if si < 0 || si >= len(rf.log) {
			// 防御：理论上不会发生
			rf.log = append(rf.log, args.Entries[j:]...)
			logChanged = true
			break
		}

		if rf.log[si].Term != args.Entries[j].Term {
			// 冲突：截断后追加
			rf.log = rf.log[:si]
			rf.log = append(rf.log, args.Entries[j:]...)
			logChanged = true
			break
		}
	}

	if logChanged {
		rf.persist()
	}

	// 4) 更新 commitIndex
	newCommit := args.LeaderCommit
	if newCommit > rf.lastIndexLocked() {
		newCommit = rf.lastIndexLocked()
	}
	if newCommit > rf.commitIndex {
		rf.commitIndex = newCommit
		rf.applyCond.Broadcast()
	}

	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
    return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

func (rf *Raft) advanceCommitIndexLocked() {
	if rf.state != Leader {
		return
	}
	n := len(rf.peers)
	last := rf.lastIndexLocked()

	for N := last; N > rf.commitIndex; N-- {
		// 只提交当前 term 的日志
		if rf.termAtLocked(N) != rf.currentTerm {
			continue
		}
		cnt := 1
		for i := 0; i < n; i++ {
			if i != rf.me && rf.matchIndex[i] >= N {
				cnt++
			}
		}
		if cnt*2 > n {
			rf.commitIndex = N
			rf.applyCond.Broadcast()
			break
		}
	}
}

// func (rf *Raft) replicateTo(server int, term int) {
// 	// 组装 args（锁内读状态、锁外 RPC）
// 	rf.mu.Lock()
// 	if rf.state != Leader || rf.currentTerm != term {
// 		rf.mu.Unlock()
// 		return
// 	}

// 	next := rf.nextIndex[server]
// 	if next < 1 {
// 		next = 1
// 	}
// 	prev := next - 1
// 	prevTerm := rf.log[prev].Term
// 	entries := append([]LogEntry(nil), rf.log[next:]...)

// 	args := AppendEntriesArgs{
// 		Term:         term,
// 		LeaderId:     rf.me,
// 		PrevLogIndex: prev,
// 		PrevLogTerm:  prevTerm,
// 		Entries:      entries,
// 		LeaderCommit: rf.commitIndex,
// 	}
// 	rf.mu.Unlock()

// 	var reply AppendEntriesReply
// 	ok := rf.sendAppendEntries(server, &args, &reply)
// 	if !ok {
// 		return
// 	}

// 	rf.mu.Lock()
// 	defer rf.mu.Unlock()

// 	if rf.state != Leader || rf.currentTerm != term {
// 		return
// 	}
// 	if reply.Term > rf.currentTerm {
// 		rf.becomeFollowerLocked(reply.Term)
// 		return
// 	}

// 	if reply.Success {
// 		newMatch := args.PrevLogIndex + len(args.Entries)
// 		if newMatch > rf.matchIndex[server] {
// 			rf.matchIndex[server] = newMatch
// 			rf.nextIndex[server] = newMatch + 1
// 		}
// 		rf.advanceCommitIndexLocked()
// 		return
// 	}

// 	// 失败：回退 nextIndex（用冲突提示加速）
// 	if reply.ConflictTerm == -1 {
// 		rf.nextIndex[server] = reply.ConflictIndex
// 	} else {
// 		// 在 leader log 里找 ConflictTerm 的最后一个位置
// 		last := -1
// 		for i := len(rf.log) - 1; i >= 1; i-- {
// 			if rf.log[i].Term == reply.ConflictTerm {
// 				last = i
// 				break
// 			}
// 		}
// 		if last != -1 {
// 			rf.nextIndex[server] = last + 1
// 		} else {
// 			rf.nextIndex[server] = reply.ConflictIndex
// 		}
// 	}
// 	if rf.nextIndex[server] < 1 {
// 		rf.nextIndex[server] = 1
// 	}
// }

func (rf *Raft) replicateTo(server int, term int) {
	const maxEntriesPerAppend = 64 // 每次最多复制 64 条，别一口气发整个后缀

	// ---- 1) 锁内读状态，构造 RPC 参数 ----
	rf.mu.Lock()
	if rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	next := rf.nextIndex[server]

	// 1.1 follower 需要的 next 已经在快照之前 -> 发快照
	if next <= rf.lastIncludedIndex {
		args := InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              append([]byte(nil), rf.snapshot...),
		}
		rf.mu.Unlock()

		var reply InstallSnapshotReply
		if ok := rf.sendInstallSnapshot(server, &args, &reply); !ok {
			return
		}

		rf.mu.Lock()
		defer rf.mu.Unlock()
		if rf.state != Leader || rf.currentTerm != term {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term)
			return
		}
		// 安装成功后：对方至少到快照点
		if rf.matchIndex[server] < args.LastIncludedIndex {
			rf.matchIndex[server] = args.LastIncludedIndex
		}
		if rf.nextIndex[server] < args.LastIncludedIndex+1 {
			rf.nextIndex[server] = args.LastIncludedIndex + 1
		}
		return
	}

	// 1.2 正常 AppendEntries（批量发送）
	prev := next - 1
	prevTerm := rf.termAtLocked(prev)

	lastIdx := rf.lastIndexLocked()

	var entries []LogEntry
	if next <= lastIdx {
		start := rf.sliceIndexLocked(next) // next 的 slice 下标
		endLogical := next + maxEntriesPerAppend - 1
		if endLogical > lastIdx {
			endLogical = lastIdx
		}
		end := rf.sliceIndexLocked(endLogical) + 1 // 右开区间

		// 防御：理论上 sliceIndexLocked 不该出界，但稳一点
		if start < 1 { start = 1 }
		if end < start {
			end = start
		}
		if end > len(rf.log) {
			end = len(rf.log)
		}

		entries = append([]LogEntry(nil), rf.log[start:end]...)
	} else {
		// next == lastIdx+1，心跳
		entries = nil
	}

	leaderCommit := rf.commitIndex
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	}
	rf.mu.Unlock()

	// ---- 2) 锁外 RPC ----
	var reply AppendEntriesReply
	if ok := rf.sendAppendEntries(server, &args, &reply); !ok {
		return
	}

	// ---- 3) 锁内处理返回 ----
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader || rf.currentTerm != term {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > rf.matchIndex[server] {
			rf.matchIndex[server] = newMatch
			rf.nextIndex[server] = newMatch + 1
		}
		rf.advanceCommitIndexLocked()
		return
	}

	// ---- 4) 失败：用 conflict hint 回退 nextIndex（修复逻辑 index 映射） ----
	if reply.ConflictTerm == -1 {
		// follower 缺 log：让 leader 直接跳到它提示的 ConflictIndex
		rf.nextIndex[server] = reply.ConflictIndex
	} else {
		// 找 leader log 中 conflictTerm 的“最后一次出现”的逻辑 index
		last := -1
		for k := len(rf.log) - 1; k >= 0; k-- {
			if rf.log[k].Term == reply.ConflictTerm {
				// 关键：slice 下标 k -> 逻辑 index = lastIncludedIndex + k
				last = rf.lastIncludedIndex + k
				break
			}
		}
		if last != -1 {
			rf.nextIndex[server] = last + 1
		} else {
			rf.nextIndex[server] = reply.ConflictIndex
		}
	}

	// 只需要保证 nextIndex >= 1；允许 nextIndex <= lastIncludedIndex 来触发发送 snapshot
	if rf.nextIndex[server] < 1 {
		rf.nextIndex[server] = 1
	}
}

func (rf *Raft) broadcastAppendEntries(term int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	term = rf.currentTerm
	rf.mu.Unlock()

	for i := 0; i < len(rf.peers); i++ {
		if i == rf.me {
			continue
		}
		go rf.replicateTo(i, term)
	}
}

func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		for !rf.pendingSnap && rf.commitIndex <= rf.lastApplied && !rf.killed() {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		// 1) 先处理 pending snapshot（保证顺序）
		if rf.pendingSnap {
			snap := append([]byte(nil), rf.pendingSnapData...)
			idx := rf.pendingSnapIndex
			term := rf.pendingSnapTerm
			rf.pendingSnap = false

			// snapshot 覆盖到 idx，认为 service 应用后 lastApplied 至少到 idx
			if rf.lastApplied < idx {
				rf.lastApplied = idx
			}
			if rf.commitIndex < idx {
				rf.commitIndex = idx
			}

			rf.mu.Unlock()
			rf.applyCh <- raftapi.ApplyMsg{
				SnapshotValid: true,
				Snapshot:      snap,
				SnapshotIndex: idx,
				SnapshotTerm:  term,
			}
			continue
		}

		// 2) 正常 apply log entries
		start := rf.lastApplied + 1
		if start < rf.lastIncludedIndex+1 {
			start = rf.lastIncludedIndex + 1
		}
		end := rf.commitIndex
		if end > rf.lastIndexLocked() {
			end = rf.lastIndexLocked()
		}
		if start > end {
			rf.lastApplied = end
			rf.mu.Unlock()
			continue
		}

		startSI := rf.sliceIndexLocked(start)
		endSI := rf.sliceIndexLocked(end)

		// startSI 必须 >= 1，永远不发 dummy
		if startSI < 1 {
			startSI = 1
			start = rf.lastIncludedIndex + 1
		}
		if endSI >= len(rf.log) {
			endSI = len(rf.log) - 1
			end = rf.lastIndexLocked()
		}
		if start > end {
			rf.lastApplied = end
			rf.mu.Unlock()
			continue
		}

		entries := make([]LogEntry, end-start+1)
		copy(entries, rf.log[startSI:endSI+1])
		rf.lastApplied = end
		rf.mu.Unlock()

		for i, e := range entries {
			idx := start + i
			rf.applyCh <- raftapi.ApplyMsg{
				CommandValid: true,
				Command:      e.Command,
				CommandIndex: idx,
			}
		}
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {

	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me

	rf.rng = rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)))
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = Follower
	rf.heartbeatInterval = 100 * time.Millisecond

	// snapshot-related init
	rf.lastIncludedIndex = 0
	rf.lastIncludedTerm = 0
	rf.log = []LogEntry{{Term: 0}}
	rf.snapshot = persister.ReadSnapshot()

	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)

	// 先恢复持久化状态
	rf.readPersist(persister.ReadRaftState())
	// 恢复 snapshot bytes（readPersist 不负责读这个）
	rf.snapshot = persister.ReadSnapshot()

	// commit/lastApplied 至少从快照点开始
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex

	rf.mu.Lock()
	rf.resetElectionTimerLocked()
	rf.mu.Unlock()

	go rf.applier()
	go rf.ticker()

	return rf
}

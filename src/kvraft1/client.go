package kvraft

import (
	"sync"
	"time"

	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/tester1"
)


type Clerk struct {
	clnt    *tester.Clnt
	servers []string

	mu     sync.Mutex
	leader int // leader hint: 上一次成功的 server 下标
}

func MakeClerk(clnt *tester.Clnt, servers []string) kvtest.IKVClerk {
	ck := &Clerk{
		clnt:    clnt,
		servers: servers,
		leader:  0,
	}
	return ck
}

func (ck *Clerk) getLeader() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.leader
}

func (ck *Clerk) setLeader(i int) {
	ck.mu.Lock()
	ck.leader = i
	ck.mu.Unlock()
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	args := rpc.GetArgs{Key: key}
	n := len(ck.servers)

	for {
		start := ck.getLeader()

		for off := 0; off < n; off++ {
			si := (start + off) % n
			var reply rpc.GetReply

			ok := ck.clnt.Call(ck.servers[si], "KVServer.Get", &args, &reply)
			if !ok {
				continue
			}

			switch reply.Err {
			case rpc.OK:
				ck.setLeader(si)
				return reply.Value, reply.Version, rpc.OK
			case rpc.ErrNoKey:
				ck.setLeader(si)
				return "", reply.Version, rpc.ErrNoKey
			case rpc.ErrWrongLeader:
				// try next server
			default:
				// treat other errors as retryable
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// Put updates key with value only if the version in the
// request matches the version of the key at the server.  If the
// versions numbers don't match, the server should return
// ErrVersion.  If Put receives an ErrVersion on its first RPC, Put
// should return ErrVersion, since the Put was definitely not
// performed at the server. If the server returns ErrVersion on a
// resend RPC, then Put must return ErrMaybe to the application, since
// its earlier RPC might have been processed by the server successfully
// but the response was lost, and the the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC to server i with code like this:
// ok := ck.clnt.Call(ck.servers[i], "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key string, value string, version rpc.Tversion) rpc.Err {
	args := rpc.PutArgs{Key: key, Value: value, Version: version}
	n := len(ck.servers)

	// 只要出现过“RPC 没回包(ok==false)”，就不能确定之前是否已经执行过 Put
	// 如果之后拿到 ErrVersion，就必须返回 ErrMaybe
	uncertain := false

	for {
		start := ck.getLeader()

		for off := 0; off < n; off++ {
			si := (start + off) % n
			var reply rpc.PutReply

			ok := ck.clnt.Call(ck.servers[si], "KVServer.Put", &args, &reply)
			if !ok {
				uncertain = true
				continue
			}

			switch reply.Err {
			case rpc.OK:
				ck.setLeader(si)
				return rpc.OK
			case rpc.ErrWrongLeader:
				// 只要见到 ErrWrongLeader，就认为这次尝试“不确定”
				// 因为 server 可能“回 ErrWrongLeader，但该 Put 之后仍然 commit”
				uncertain = true
				// try next
			case rpc.ErrVersion:
				// 这个回复说明对方确实处理到了版本检查（大概率就是 leader）
				ck.setLeader(si)
				if uncertain {
					return rpc.ErrMaybe
				}
				return rpc.ErrVersion
			default:
				// retryable
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

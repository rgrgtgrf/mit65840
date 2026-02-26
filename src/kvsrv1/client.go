package kvsrv

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"6.5840/tester1"
	"sync"
	"time"
)


type Clerk struct {
	clnt   *tester.Clnt
	server string

	mu sync.RWMutex
}

func MakeClerk(clnt *tester.Clnt, server string) kvtest.IKVClerk {
	ck := &Clerk{clnt: clnt, server: server}
	// You may add code here.
	return ck
}

// Get fetches the current value and version for a key.  It returns
// ErrNoKey if the key does not exist. It keeps trying forever in the
// face of all other errors.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Get(key string) (string, rpc.Tversion, rpc.Err) {
	// You will have to modify this function.
	args := rpc.GetArgs{Key: key}

	backoff := 5 * time.Millisecond
	const maxBackoff = 200 * time.Millisecond

	for {
		var reply rpc.GetReply

		ok := ck.clnt.Call(ck.server, "KVServer.Get", &args, &reply)
		if ok {
			// 只要是确定性结果就返回：OK 或 ErrNoKey
			if reply.Err == rpc.OK || reply.Err == rpc.ErrNoKey {
				return reply.Value, reply.Version, reply.Err
			}
			// 其他 Err 一律当成暂时性错误，继续重试
		}

		time.Sleep(backoff)
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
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
// but the response was lost, and the Clerk doesn't know if
// the Put was performed or not.
//
// You can send an RPC with code like this:
// ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)
//
// The types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. Additionally, reply must be passed as a pointer.
func (ck *Clerk) Put(key, value string, version rpc.Tversion) rpc.Err {
	// You will have to modify this function.
	args := rpc.PutArgs{Key: key, Value: value, Version: version}

	backoff := 5 * time.Millisecond
	const maxBackoff = 200 * time.Millisecond

	for {
		var reply rpc.PutReply
		ok := ck.clnt.Call(ck.server, "KVServer.Put", &args, &reply)

		if ok {
			// 明确结果就直接返回
			if reply.Err == rpc.OK || reply.Err == rpc.ErrVersion || reply.Err == rpc.ErrNoKey {
				return reply.Err
			}
			// 其它错误按“暂时性”继续重试
		} else {
			// RPC 失败：不确定 Put 有没有执行过 -> 用 Get 确认状态
			curVal, curVer, ge := ck.Get(key) // 你前面已经把 Get 改成会一直重试了
			if ge == rpc.OK {
				// 约定：成功 Put(version=v) 会把版本推进到 v+1
				if curVer == version + 1 && curVal == value {
					// 状态已经是我们想写入的样子，但我们没拿到 Put 的回复
					return rpc.ErrMaybe
				}
				// 如果版本已经不是 version 了（且不是 version+1 且值匹配），那这次 Put 反正不可能再成功了
				if curVer != version {
					return rpc.ErrVersion
				}
				// curVer == version：说明还没生效，继续重试
			} else if ge == rpc.ErrNoKey {
				// key 不存在：说明 Put 很可能没生效（尤其是 version==0 的创建场景）
				// 继续重试
			}
		}

		time.Sleep(backoff)
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

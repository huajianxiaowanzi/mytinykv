# TestLeaderSyncFollowerLog2AB 问题分析

## 问题

测试 `TestLeaderSyncFollowerLog2AB` 失败，Follower 的 `committed` 值不正确：

- 期望：`committed: 12`
- 实际：`committed: 11`

## 问题流程分析

```
1. Leader 追加 noop（index 11）和测试 entry（index 12），committed = 10（初始值）
2. Leader 广播 MsgAppend（带 m.Commit = 10）
3. Follower reject（没有 index 10），然后 retry 成功
4. Follower 追加 index 10-12，但 committed = min(10, 12) = 10
5. Follower 发送 AppendResponse（Index=12）
6. Leader 收到 response，Match = 12，调用 updateCommit()
7. updateCommit 发现大多数 Match >= 12，且 term=8（当前 term），所以 committed = 12
8. 但 Leader 没有发送新消息告诉 Follower committed 变成 12 了！
```

## 根本原因

Follower 的 `committed` 只能在收到带 `Commit` 字段的消息时更新。

**问题1**：`sendHeartbeat` 没有携带 `Commit` 字段

```go
func (r *Raft) sendHeartbeat(to uint64) {
    m := pb.Message{
        MsgType: pb.MessageType_MsgHeartbeat,
        // 缺少 Commit 字段！
    }
}
```

**问题2**：`handleAppendResponse` 在 `updateCommit` 后没有通知 Follower 新的 committed

```go
func (r *Raft) handleAppendResponse(m pb.Message) {
    ...
    r.updateCommit()  // 更新了 committed
    // 但没有发送新消息通知 Follower！
}
```

## 修复方案

### 方案1：在 sendHeartbeat 中添加 Commit 字段

```go
func (r *Raft) sendHeartbeat(to uint64) {
    m := pb.Message{
        MsgType: pb.MessageType_MsgHeartbeat,
        To:      to,
        From:    r.id,
        Term:    r.Term,
        Commit:  r.RaftLog.committed,  // 添加这个
    }
    r.msgs = append(r.msgs, m)
}
```

### 方案2：在 handleAppendResponse 中发送更新消息

```go
func (r *Raft) handleAppendResponse(m pb.Message) {
    ...
    oldCommit := r.RaftLog.committed
    r.updateCommit()
    if r.RaftLog.committed > oldCommit {
        // 通知所有节点新的 committed
        for id := range r.Prs {
            if id != r.id {
                r.sendAppend(id)
            }
        }
    }
}
```

## 相关代码位置

- `raft/raft.go:194` - `sendAppend`
- `raft/raft.go:222` - `sendHeartbeat`
- `raft/raft.go:404` - `handleAppendResponse`
- `raft/raft.go:422` - `updateCommit`
- `raft/raft.go:557` - `handleAppendEntries`（Follower 处理）
- `raft/raft_paper_test.go:683` - 测试定义

## Why

Raft 协议要求 Leader 通过 AppendEntries/Heartbeat 消息的 `Commit` 字段告知 Follower 哪些日志已提交。如果没有携带这个字段或没有及时发送消息，Follower 的 `committed` 无法及时更新。

## How to apply

当 Leader 的 `committed` 更新时（无论是通过 heartbeat 还是 append response），必须确保 Follower 能收到带有新 `Commit` 值的消息。
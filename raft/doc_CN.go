// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/*
Package raft 以eraftpb包中定义的Protocol Buffer格式发送和接收消息。

Raft是一个协议，通过它集群中的节点可以维护一个复制的状态机。
状态机通过使用复制日志来保持同步。
有关Raft的更多详细信息，请参阅Diego Ongaro和John Ousterhout的
"In Search of an Understandable Consensus Algorithm"
(https://ramcloud.stanford.edu/raft.pdf)。

使用

Raft中的主要对象是一个Node。你可以使用raft.StartNode从头开始启动一个Node，
或者使用raft.RestartNode从某个初始状态启动一个Node。

从头开始启动一个节点：

	storage := raft.NewMemoryStorage()
	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	}
	n := raft.StartNode(c, []raft.Peer{{ID: 0x02}, {ID: 0x03}})

从之前的状态重启一个节点：

	storage := raft.NewMemoryStorage()

	// 从持久化的快照、状态和条目中恢复内存存储。
	storage.ApplySnapshot(snapshot)
	storage.SetHardState(state)
	storage.Append(entries)

	c := &Config{
	  ID:              0x01,
	  ElectionTick:    10,
	  HeartbeatTick:   1,
	  Storage:         storage,
	  MaxInflightMsgs: 256,
	}

	// 重启Raft而不需要对等节点信息。
	// 对等节点信息已经包含在存储中。
	n := raft.RestartNode(c)

现在你持有一个Node，你有几个责任：

首先，你必须从Node.Ready()通道读取并处理它包含的更新。
这些步骤可以并行执行，除了第2步中注明的情况。

 1. 如果HardState、Entries和Snapshot不为空，将它们写入持久存储。
    注意，当写入索引为i的Entry时，任何之前持久化的索引>=i的条目必须被丢弃。

 2. 将所有Messages发送到To字段中命名的节点。重要的是，
    在最新的HardState被持久化到磁盘之前，不能发送任何消息，
    并且任何之前Ready批次写入的所有Entries都必须被发送
    （消息可以在同一批次的条目被持久化时发送）。

    注意：编组消息不是线程安全的；重要的是确保在编组时
    没有新的条目被持久化。实现这一点的最简单方法是
    直接在你的主Raft循环中序列化消息。

 3. 应用Snapshot（如果有）和CommittedEntries到状态机。
    如果任何已提交的Entry的类型是EntryType_EntryConfChange，
    调用Node.ApplyConfChange()将其应用到节点。
    配置变更可以在这一点被取消，通过在调用ApplyConfChange之前
    将NodeId字段设置为零（但ApplyConfChange必须以某种方式被调用，
    取消的决定必须仅基于状态机，而不是外部信息，如观察到的节点健康状况）。

 4. 调用Node.Advance()以表示准备好接收下一批更新。
    这可以在第1步之后的任何时间完成，尽管所有更新必须按照
    Ready返回的顺序进行处理。

其次，所有持久化的日志条目必须通过Storage接口的实现提供。
提供的MemoryStorage类型可以用于此目的（如果你在重启时重新填充其状态），
或者你可以提供自己的磁盘支持的实现。

第三，当你从另一个节点接收到消息时，将其传递给Node.Step：

	func recvRaftRPC(ctx context.Context, m eraftpb.Message) {
		n.Step(ctx, m)
	}

最后，你需要定期调用Node.Tick()（可能通过time.Ticker）。
Raft有两个重要的超时：心跳和选举超时。但是，在Raft包内部，
时间由抽象的"tick"表示。

完整的状态机处理循环看起来像这样：

	for {
	  select {
	  case <-s.Ticker:
	    n.Tick()
	  case rd := <-s.Node.Ready():
	    saveToStorage(rd.State, rd.Entries, rd.Snapshot)
	    send(rd.Messages)
	    if !raft.IsEmptySnap(rd.Snapshot) {
	      processSnapshot(rd.Snapshot)
	    }
	    for _, entry := range rd.CommittedEntries {
	      process(entry)
	      if entry.Type == eraftpb.EntryType_EntryConfChange {
	        var cc eraftpb.ConfChange
	        cc.Unmarshal(entry.Data)
	        s.Node.ApplyConfChange(cc)
	      }
	    }
	    s.Node.Advance()
	  case <-s.done:
	    return
	  }
	}

要从你的节点提议对状态机的更改，取你的应用数据，
将其序列化为字节切片并调用：

	n.Propose(data)

如果提议被提交，数据将出现在类型为
eraftpb.EntryType_EntryNormal的已提交条目中。
不能保证提议的命令会被提交；你可能需要在超时后重新提议。

要在集群中添加或移除一个节点，构建ConfChange结构'cc'并调用：

	n.ProposeConfChange(cc)

配置变更被提交后，将返回一些类型为
eraftpb.EntryType_EntryConfChange的已提交条目。
你必须通过以下方式将其应用到节点：

	var cc eraftpb.ConfChange
	cc.Unmarshal(data)
	n.ApplyConfChange(cc)

注意：一个ID代表集群中一个唯一的节点，永远如此。
一个给定的ID必须只被使用一次，即使旧节点已被移除。
这意味着例如IP地址作为节点ID很差，因为它们可能被重用。
节点ID必须非零。

实现说明

这个实现与最终的Raft论文
(https://ramcloud.stanford.edu/~ongaro/thesis.pdf)是最新的，
尽管我们的成员变更协议实现与第4章中描述的有所不同。
关键不变量是成员变更一次发生一个节点被保留，
但在我们的实现中，成员变更在其条目被应用时生效，
而不是在它被添加到日志时（所以条目在旧成员身份下被提交，
而不是新的）。这在安全性方面是等价的，
因为旧配置和新配置保证重叠。

为了确保我们不会尝试通过匹配日志位置同时提交两个成员变更
（这是不安全的，因为它们应该有不同的仲裁要求），
我们只是禁止任何提议的成员变更，而任何未提交的变更出现在
领导者的日志中。

当你尝试从两成员集群中移除一个成员时，这种方法引入了一个问题：
如果其中一个成员在另一个成员收到confchange条目的提交之前死亡，
那么该成员无法再被移除，因为集群无法取得进展。
因此，强烈建议在每个集群中使用三个或更多节点。

# MessageType

Package raft以Protocol Buffer格式发送和接收消息（定义在eraftpb包中）。
每个状态（追随者、候选人、领导者）在使用给定的eraftpb.Message推进时
实现自己的'step'方法（'stepFollower'、'stepCandidate'、'stepLeader'）。
每个step由其eraftpb.MessageType确定。注意，每个step都由一个通用方法'Step'检查，
该方法安全检查节点的任期和传入消息，以防止陈旧的日志条目：

	'MessageType_MsgHup'用于选举。如果一个节点是追随者或候选人，
	'raft'结构中的'tick'函数被设置为'tickElection'。如果追随者或
	候选人在选举超时前没有收到任何心跳，它将'MessageType_MsgHup'
	传递给其Step方法并成为（或保持）候选人以开始新的选举。

	'MessageType_MsgBeat'是一个内部类型，它向领导者发出信号以发送
	'MessageType_MsgHeartbeat'类型的心跳。如果一个节点是领导者，
	'raft'结构中的'tick'函数被设置为'tickHeartbeat'，
	并触发领导者定期向其追随者发送'MessageType_MsgHeartbeat'消息。

	'MessageType_MsgPropose'提议将数据追加到其日志条目。这是一个特殊
	类型，用于将提议重定向到领导者。因此，send方法用其HardState的任期
	覆盖eraftpb.Message的任期，以避免将其本地任期附加到'MessageType_MsgPropose'。
	当'MessageType_MsgPropose'被传递到领导者的'Step'方法时，
	领导者首先调用'appendEntry'方法将条目追加到其日志，
	然后调用'bcastAppend'方法将这些条目发送到其对等节点。
	当传递给候选人时，'MessageType_MsgPropose'被丢弃。
	当传递给追随者时，'MessageType_MsgPropose'由send方法存储在追随者的邮箱(msgs)中。
	它与发送者的ID一起存储，稍后由rafthttp包转发给领导者。

	'MessageType_MsgAppend'包含要复制的日志条目。领导者调用bcastAppend，
	它调用sendAppend，它以'MessageType_MsgAppend'类型发送即将被复制的日志。
	当'MessageType_MsgAppend'被传递到候选人的Step方法时，
	候选人恢复为追随者，因为它表示有一个有效的领导者发送
	'MessageType_MsgAppend'消息。候选人和追随者以'MessageType_MsgAppendResponse'类型
	响应此消息。

	'MessageType_MsgAppendResponse'是对日志复制请求('MessageType_MsgAppend')的响应。
	当'MessageType_MsgAppend'被传递到候选人或追随者的Step方法时，
	它通过调用'handleAppendEntries'方法响应，该方法向Raft邮箱发送
	'MessageType_MsgAppendResponse'。

	'MessageType_MsgRequestVote'请求投票进行选举。当一个节点是追随者或
	候选人，并且'MessageType_MsgHup'被传递到其Step方法时，
	节点调用'campaign'方法来竞选成为领导者。一旦'campaign'方法被调用，
	节点成为候选人并向集群中的对等节点发送'MessageType_MsgRequestVote'
	以请求投票。当传递到领导者或候选人的Step方法，
	并且消息的Term低于领导者或候选人的Term时，
	'MessageType_MsgRequestVote'将被拒绝（返回'MessageType_MsgRequestVoteResponse'，Reject为true）。
	如果领导者或候选人收到具有更高任期的'MessageType_MsgRequestVote'，
	它将恢复为追随者。当'MessageType_MsgRequestVote'被传递到追随者时，
	它仅在发送者的最后任期大于'MessageType_MsgRequestVote'的任期，
	或发送者的最后任期等于'MessageType_MsgRequestVote'的任期但
	发送者的最后提交索引大于或等于追随者的时才投票给发送者。

	'MessageType_MsgRequestVoteResponse'包含来自投票请求的响应。
	当'MessageType_MsgRequestVoteResponse'被传递到候选人时，
	候选人计算它赢得了多少票。如果超过多数（仲裁），
	它成为领导者并调用'bcastAppend'。如果候选人收到多数票的否决，
	它恢复为追随者。

	'MessageType_MsgSnapshot'请求安装快照消息。当一个节点刚刚成为领导者
	或领导者收到'MessageType_MsgPropose'消息时，它调用'bcastAppend'方法，
	然后调用'sendAppend'方法给每个追随者。在'sendAppend'中，
	如果领导者无法获取任期或条目，领导者通过发送'MessageType_MsgSnapshot'
	类型消息请求快照。

	'MessageType_MsgHeartbeat'从领导者发送心跳。当'MessageType_MsgHeartbeat'
	被传递到候选人，并且消息的任期高于候选人的任期时，
	候选人恢复为追随者并从此心跳中的提交索引更新其提交索引。
	并将消息发送到其邮箱。当'MessageType_MsgHeartbeat'被传递到
	追随者的Step方法，并且消息的任期高于追随者的任期时，
	追随者用消息中的ID更新其leaderID。

	'MessageType_MsgHeartbeatResponse'是对'MessageType_MsgHeartbeat'的响应。
	当'MessageType_MsgHeartbeatResponse'被传递到领导者的Step方法时，
	领导者知道哪个追随者响应了。
*/
package raft

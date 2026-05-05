# Project2 RaftKV

Raft是一个被设计得易于理解的共识算法。你可以在[Raft网站](https://raft.github.io/)上阅读关于Raft本身的材料、Raft的交互式可视化和其他资源，包括[扩展Raft论文](https://raft.github.io/raft.pdf)。

在这个项目中，你将实现一个基于Raft的高可用KV服务器，这不仅需要你实现Raft算法，还需要实际使用它，并为你带来更多挑战，如使用`badger`管理Raft的持久化状态、为快照消息添加流控等。

这个项目有3个部分需要你完成，包括：

- 实现基础Raft算法
- 在Raft之上构建容错的KV服务器
- 添加Raftlog GC和快照的支持

## Part A

### 代码

在这部分中，你将实现基础Raft算法。你需要实现的代码在`raft/`目录下。在`raft/`目录中，有一些骨架代码和测试用例等着你。你要实现的Raft算法与上层应用有一个设计良好的接口。此外，它使用逻辑时钟（这里称为tick）来测量选举和心跳超时，而不是物理时钟。也就是说，不要在Raft模块本身中设置计时器，上层应用负责通过调用`RawNode.Tick()`来推进逻辑时钟。除此之外，消息的发送和接收以及其他事情都是异步处理的，何时实际执行这些事情也由上层应用决定（详见下文）。例如，Raft不会阻塞等待任何请求消息的响应。

在实现之前，请先查看这部分的提示。你还应该粗略查看proto文件`proto/proto/eraftpb.proto`。Raft发送和接收的消息以及相关结构定义在那里，你将在实现中使用它们。注意，与Raft论文不同，它将心跳和AppendEntries分为不同的消息，以使逻辑更清晰。

这部分可以分解为3个步骤，包括：

- 领导者选举
- 日志复制
- 原始节点接口

### 实现Raft算法

`raft/raft.go`中的`raft.Raft`提供了Raft算法的核心，包括消息处理、驱动逻辑时钟等。有关更多实现指南，请查看`raft/doc.go`，其中包含概述设计和这些`MessageTypes`负责的内容。

#### 领导者选举

要实现领导者选举，你可能想从`raft.Raft.tick()`开始，它用于将内部逻辑时钟推进一个tick，从而驱动选举超时或心跳超时。你现在不需要关心消息的发送和接收逻辑。如果你需要发送消息，只需将其推送到`raft.Raft.msgs`，Raft收到的所有消息都将传递给`raft.Raft.Step()`。测试代码将从`raft.Raft.msgs`获取消息，并通过`raft.Raft.Step()`传递响应消息。`raft.Raft.Step()`是消息处理的入口，你应该处理`MsgRequestVote`、`MsgHeartbeat`及其响应等消息。还请实现测试存根函数并让它们被正确调用，如`raft.Raft.becomeXXX`，它用于在Raft角色改变时更新Raft内部状态。

你可以运行`make project2aa`来测试实现，并在这部分末尾查看一些提示。

#### 日志复制

要实现日志复制，你可能想从处理发送方和接收方两端的`MsgAppend`和`MsgAppendResponse`开始。查看`raft/log.go`中的`raft.RaftLog`，这是一个帮助你管理Raft日志的辅助结构。在这里，你还需要通过`raft/storage.go`中定义的`Storage`接口与上层应用交互，以获取持久化数据，如日志条目和快照。

你可以运行`make project2ab`来测试实现，并在这部分末尾查看一些提示。

### 实现原始节点接口

`raft/rawnode.go`中的`raft.RawNode`是我们与上层应用交互的接口，`raft.RawNode`包含`raft.Raft`并提供一些包装函数，如`RawNode.Tick()`和`RawNode.Step()`。它还提供`RawNode.Propose()`让上层应用提议新的Raft日志。

另一个重要的结构`Ready`也定义在这里。当处理消息或推进逻辑时钟时，`raft.Raft`可能需要与上层应用交互，例如：

- 向其他对等节点发送消息
- 将日志条目保存到稳定存储
- 保存硬状态，如任期、提交索引和投票到稳定存储
- 将已提交的日志条目应用到状态机
- 等等

但这些交互不会立即发生，而是被封装在`Ready`中，由`RawNode.Ready()`返回给上层应用。何时调用`RawNode.Ready()`和处理它由上层应用决定。处理返回的`Ready`后，上层应用还需要调用一些函数，如`RawNode.Advance()`来更新`raft.Raft`的内部状态，如应用索引、稳定日志索引等。

你可以运行`make project2ac`来测试实现，运行`make project2a`来测试整个Part A。

> 提示：
>
> - 向`raft.Raft`、`raft.RaftLog`、`raft.RawNode`和`eraftpb.proto`中的消息添加你需要的任何状态
> - 测试假设第一次启动Raft时应该有任期0
> - 测试假设新选举的领导者应该在其任期中追加一个noop条目
> - 测试假设一旦领导者推进其提交索引，它将通过`MessageType_MsgAppend`消息广播提交索引
> - 测试不为本地消息设置任期，`MessageType_MsgHup`、`MessageType_MsgBeat`和`MessageType_MsgPropose`
> - 日志条目的追加在领导者和非领导者之间差异很大，有不同的来源、检查和处理，要小心
> - 不要忘记选举超时应该在对等节点之间不同
> - `rawnode.go`中的一些包装函数可以用`raft.Step(本地消息)`实现
> - 启动新Raft时，从`Storage`获取最后的稳定状态来初始化`raft.Raft`和`raft.RaftLog`

## Part B

在这部分中，你将使用Part A中实现的Raft模块构建一个容错的键值存储服务。你的键值服务将是一个复制状态机，由多个使用Raft进行复制的键值服务器组成。只要大多数服务器活着并能通信，你的键值服务应该继续处理客户端请求，尽管存在其他故障或网络分区。

在project1中，你已经实现了一个独立的KV服务器，所以你应该已经熟悉KV服务器API和`Storage`接口。

在介绍代码之前，你需要首先理解三个术语：`Store`、`Peer`和`Region`，它们定义在`proto/proto/metapb.proto`中。

- Store代表一个tinykv-server实例
- Peer代表在Store上运行的Raft节点
- Region是对等节点的集合，也称为Raft组

![region](imgs/region.png)

为了简单起见，project2中一个Store上只有一个Peer，一个集群中只有一个Region。所以你现在不需要考虑Region的范围。多个Region将在project3中进一步介绍。

### 代码

首先，你应该查看`kv/storage/raft_storage/raft_server.go`中的`RaftStorage`，它也实现了`Storage`接口。与直接写入或读取底层引擎的`StandaloneStorage`不同，它首先将每个写入和读取请求发送到Raft，然后在Raft提交请求后对底层引擎进行实际的写入和读取。通过这种方式，它可以保持多个Store之间的一致性。

`RaftStorage`创建一个`Raftstore`来驱动Raft。当调用`Reader`或`Write`函数时，它实际上通过通道（`raftWorker`的`raftCh`）向raftstore发送一个定义在`proto/proto/raft_cmdpb.proto`中的`RaftCmdRequest`，包含四种基本命令类型（Get/Put/Delete/Snap），并在Raft提交和应用命令后返回响应。`Reader`和`Write`函数的`kvrpc.Context`参数现在很有用，它从客户端的角度携带Region信息，并作为`RaftCmdRequest`的头部传递。这些信息可能是不正确或陈旧的，所以raftstore需要检查它们并决定是否提议请求。

然后，TinyKV的核心来了——raftstore。结构有点复杂，阅读TiKV参考以更好地理解设计：

- <https://pingcap.com/blog-cn/the-design-and-implementation-of-multi-raft/#raftstore>  (中文版本)
- <https://pingcap.com/blog/design-and-implementation-of-multi-raft/#raftstore> (英文版本)

raftstore的入口是`Raftstore`，见`kv/raftstore/raftstore.go`。它启动一些worker来异步处理特定任务，其中大多数现在没有使用，所以你可以忽略它们。你只需要关注`raftWorker`（`kv/raftstore/raft_worker.go`）。

整个过程分为两部分：Raft worker轮询`raftCh`获取消息，包括基础tick来驱动Raft模块和要作为Raft条目提议的Raft命令；它从Raft模块获取和处理ready，包括发送Raft消息、持久化状态、将已提交的条目应用到状态机。一旦应用，返回响应给客户端。

### 实现对等节点存储

对等节点存储是你通过Part A中的`Storage`接口与之交互的东西，但除了Raft日志外，对等节点存储还管理其他持久化元数据，这对于在重启后恢复一致的状态机非常重要。此外，`proto/proto/raft_serverpb.proto`中定义了三个重要的状态：

- RaftLocalState：用于存储当前Raft的HardState和最后的日志索引
- RaftApplyState：用于存储Raft应用的最后日志索引和一些截断的日志信息
- RegionLocalState：用于存储Region信息和该Store上对应的Peer状态。Normal表示这个Peer是正常的，Tombstone表示这个Peer已从Region中移除，无法加入Raft组

这些状态存储在两个badger实例中：raftdb和kvdb：

- raftdb存储Raft日志和`RaftLocalState`
- kvdb在不同的列族中存储键值数据、`RegionLocalState`和`RaftApplyState`。你可以将kvdb视为Raft论文中提到的状态机

格式如下，`kv/raftstore/meta`中提供了一些辅助函数，并使用`writebatch.SetMeta()`将它们设置到badger中。

| Key              | KeyFormat                        | Value            | DB   |
| :--------------- | :------------------------------- | :--------------- | :--- |
| raft_log_key     | 0x01 0x02 region_id 0x01 log_idx | Entry            | raft |
| raft_state_key   | 0x01 0x02 region_id 0x02         | RaftLocalState   | raft |
| apply_state_key  | 0x01 0x02 region_id 0x03         | RaftApplyState   | kv   |
| region_state_key | 0x01 0x03 region_id 0x01         | RegionLocalState | kv   |

> 你可能想知道为什么TinyKV需要两个badger实例。实际上，它可以只使用一个badger来存储Raft日志和状态机数据。分离成两个实例只是为了与TiKV设计保持一致。

这些元数据应该在`PeerStorage`中创建和更新。创建PeerStorage时，见`kv/raftstore/peer_storage.go`。它初始化这个Peer的RaftLocalState和RaftApplyState，或在重启的情况下从底层引擎获取之前的值。注意RAFT_INIT_LOG_TERM和RAFT_INIT_LOG_INDEX的值都是5（只要大于1），而不是0。不将其设置为0的原因是为了与配置变更后被动创建的Peer的情况区分。你现在可能不太理解，所以只需记住，详细信息将在project3b中实现配置变更时描述。

你在这部分需要实现的代码只有一个函数：`PeerStorage.SaveReadyState`，这个函数的作用是将`raft.Ready`中的数据保存到badger，包括追加日志条目和保存Raft硬状态。

要追加日志条目，只需将`raft.Ready.Entries`中的所有日志条目保存到raftdb，并删除任何之前追加的永远不会被提交的日志条目。同时，更新对等节点存储的`RaftLocalState`并将其保存到raftdb。

保存硬状态也很简单，只需更新对等节点存储的`RaftLocalState.HardState`并将其保存到raftdb。

> 提示：
>
> - 使用`WriteBatch`一次性保存这些状态。
> - 查看`peer_storage.go`中的其他函数，了解如何读写这些状态。
> - 设置环境变量LOG_LEVEL=debug，这可能会帮助你调试，也可以查看所有可用的[日志级别](../log/log.go)。

### 实现Raft ready过程

在project2 part A中，你已经构建了一个基于tick的Raft模块。现在你需要编写外部过程来驱动它。大部分代码已经在`kv/raftstore/peer_msg_handler.go`和`kv/raftstore/peer.go`下实现。所以你需要学习代码并完成`proposeRaftCommand`和`HandleRaftReady`的逻辑。以下是框架的一些解释。

Raft`RawNode`已经用`PeerStorage`创建并存储在`peer`中。在Raft worker中，你可以看到它取出`peer`并用`peerMsgHandler`包装它。`peerMsgHandler`主要有两个函数：一个是`HandleMsg`，另一个是`HandleRaftReady`。

`HandleMsg`处理从raftCh接收的所有消息，包括调用`RawNode.Tick()`来驱动Raft的`MsgTypeTick`、包装来自客户端请求的`MsgTypeRaftCmd`和Raft对等节点之间传输的消息`MsgTypeRaftMessage`。所有消息类型定义在`kv/raftstore/message/msg.go`中。你可以查看它的详细信息，其中一些将在后续部分中使用。

消息处理后，Raft节点应该有一些状态更新。所以`HandleRaftReady`应该从Raft模块获取ready并执行相应的操作，如持久化日志条目、应用已提交的条目和通过网络向其他对等节点发送Raft消息。

在伪代码中，raftstore使用Raft如下：

``` go
for {
  select {
  case <-s.Ticker:
    Node.Tick()
  default:
    if Node.HasReady() {
      rd := Node.Ready()
      saveToStorage(rd.State, rd.Entries, rd.Snapshot)
      send(rd.Messages)
      for _, entry := range rd.CommittedEntries {
        process(entry)
      }
      s.Node.Advance(rd)
    }
}
```

之后，读或写的整个过程将如下所示：

- 客户端调用RPC RawGet/RawPut/RawDelete/RawScan
- RPC处理程序调用`RaftStorage`相关方法
- `RaftStorage`向raftstore发送Raft命令请求，并等待响应
- `RaftStore`将Raft命令请求提议为Raft日志
- Raft模块追加日志，并通过`PeerStorage`持久化
- Raft模块提交日志
- Raft worker在处理Raft ready时执行Raft命令，并通过回调返回响应
- `RaftStorage`从回调接收响应并返回给RPC处理程序
- RPC处理程序执行一些操作并将RPC响应返回给客户端

你应该运行`make project2b`来通过所有测试。整个测试运行一个包含多个TinyKV实例和模拟网络的模拟集群。它执行一些读写操作并检查返回值是否符合预期。

值得注意的是，错误处理是通过测试的重要部分。你可能已经注意到`proto/proto/errorpb.proto`中定义了一些错误，错误是gRPC响应的一个字段。同时，实现`error`接口的相应错误定义在`kv/raftstore/util/error.go`中，所以你可以将它们用作函数的返回值。

这些错误主要与Region相关。所以它也是`RaftCmdResponse`的`RaftResponseHeader`的成员。提议请求或应用命令时，可能会出现一些错误。如果是这样，你应该返回带有错误的Raft命令响应，然后错误将进一步传递给gRPC响应。你可以使用`kv/raftstore/cmd_resp.go`中提供的`BindRespError`在返回带有错误的响应时将这些错误转换为`errorpb.proto`中定义的错误。

在这个阶段，你可能考虑这些错误，其他的将在project3中处理：

- ErrNotLeader：Raft命令在追随者上提议。所以用它让客户端尝试其他对等节点。
- ErrStaleCommand：可能是由于领导者变更，一些日志未被提交并被新领导者的日志覆盖。但客户端不知道这一点，仍在等待响应。所以你应该返回这个让客户端知道并重试命令。

> 提示：
>
> - `PeerStorage`实现了Raft模块的`Storage`接口，你应该使用提供的方法`SaveReadyState()`来持久化Raft相关状态。
> - 使用`engine_util`中的`WriteBatch`进行多个原子写入，例如，你需要确保应用已提交的条目并在一个写批中更新应用索引。
> - 使用`Transport`向其他对等节点发送Raft消息，它在`GlobalContext`中。
> - 服务器不应该在不是大多数的一部分且没有最新数据的情况下完成get RPC。你可以只将get操作放入Raft日志，或实现Raft论文第8节中描述的只读操作的优化。
> - 不要忘记在应用日志条目时更新和持久化应用状态。
> - 你可以像TiKV一样以异步方式应用已提交的Raft日志条目。这不是必需的，尽管是提高性能的大挑战。
> - 在提议时记录命令的回调，并在应用后返回回调。
> - 对于snap命令响应，应该显式将badger Txn设置为回调。
> - 在2A之后，某些测试你可能需要多次运行以找到错误

## Part C

就你的代码而言，对于长时间运行的服务器来说，永远记住完整的Raft日志是不实际的。相反，服务器将检查Raft日志的数量，并不时丢弃超过阈值的日志条目。

在这部分中，你将基于上述两部分实现快照处理。一般来说，快照只是像AppendEntries一样的Raft消息，用于将数据复制到追随者。不同之处在于其大小，快照包含某个时间点的整个状态机数据，一次性构建和发送这样的大消息将消耗许多资源和时间，这可能会阻止其他Raft消息的处理。为了分摊这个问题，快照消息将使用独立的连接，并将数据分成块进行传输。这就是为什么TinyKV服务有快照RPC API的原因。如果你对发送和接收的详细信息感兴趣，请查看`snapRunner`和参考<https://pingcap.com/blog-cn/tikv-source-code-reading-10/>

### 代码

你需要改变的所有内容都基于Part A和Part B中编写的代码。

### 在Raft中实现

虽然我们需要对快照消息进行一些不同的处理，但从Raft算法的角度来看应该没有区别。查看proto文件中`eraftpb.Snapshot`的定义，`eraftpb.Snapshot`上的`data`字段不代表实际的状态机数据，而是上层应用使用的一些元数据，你现在可以忽略。当领导者需要向追随者发送快照消息时，它可以调用`Storage.Snapshot()`获取`eraftpb.Snapshot`，然后像发送其他Raft消息一样发送快照消息。状态机数据实际上如何构建和发送由raftstore实现，将在下一步介绍。你可以假设一旦`Storage.Snapshot()`成功返回，Raft领导者就可以安全地向追随者发送快照消息，追随者应该调用`handleSnapshot`来处理它，即只是从消息中的`eraftpb.SnapshotMetadata`恢复Raft内部状态，如任期、提交索引和成员信息等。之后，快照处理的过程就完成了。

### 在raftstore中实现

在这一步中，你需要学习raftstore的另外两个worker——raftlog-gc worker和region worker。

Raftstore根据配置`RaftLogGcCountLimit`不时检查是否需要gc日志，见`onRaftGcLogTick()`。如果是，它将提议一个Raft管理命令`CompactLogRequest`，它被包装在`RaftCmdRequest`中，就像project2 part B中实现的四种基本命令类型（Get/Put/Delete/Snap）一样。然后你需要在Raft提交时处理这个管理命令。但与Get/Put/Delete/Snap命令写入或读取状态机数据不同，`CompactLogRequest`修改元数据，即更新`RaftApplyState`中的`RaftTruncatedState`。之后，你应该通过`ScheduleCompactLog`向raftlog-gc worker调度一个任务。Raftlog-gc worker将异步执行实际的日志删除工作。

然后由于日志压缩，Raft模块可能需要发送快照。`PeerStorage`实现`Storage.Snapshot()`。TinyKV在region worker中生成快照和应用快照。调用`Snapshot()`时，它实际上向region worker发送一个任务`RegionTaskGen`。region worker的消息处理程序位于`kv/raftstore/runner/region_task.go`中。它扫描底层引擎以生成快照，并通过通道发送快照元数据。下一次Raft调用`Snapshot`时，它检查快照生成是否完成。如果是，Raft应该向其他对等节点发送快照消息，快照的发送和接收工作由`kv/storage/raft_storage/snap_runner.go`处理。你不需要深入细节，只需知道快照消息在快照被接收后将由`onRaftMsg`处理。

然后快照将在下一个Raft ready中反映，所以你应该做的任务是修改Raft ready过程以处理快照的情况。当你确定要应用快照时，你可以更新对等节点存储的内存状态，如`RaftLocalState`、`RaftApplyState`和`RegionLocalState`。同时，不要忘记将这些状态持久化到kvdb和raftdb，并从kvdb和raftdb中移除陈旧状态。此外，你还需要更新`PeerStorage.snapState`为`snap.SnapState_Applying`，并通过`PeerStorage.regionSched`向region worker发送`runner.RegionTaskApply`任务，并等待region worker完成。

你应该运行`make project2c`来通过所有测试。

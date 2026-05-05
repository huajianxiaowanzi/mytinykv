# Project3 多Raft KV存储

在project2中，你已经基于Raft构建了一个高可用的KV服务器，做得很好！但还不够。这样的KV服务器由单个Raft组支持，扩展性有限，每个写请求都必须等待提交后才能逐个写入badger，这是确保一致性的关键要求，但也限制了并发性能。

![multiraft](imgs/multiraft.png)

在这个项目中，你将实现一个基于多Raft的KV服务器，配备平衡调度器。系统由多个Raft组组成，每个Raft组负责一个单独的键范围（这里称为Region），布局如上图所示。对单个Region的请求处理方式与之前相同，但多个Region可以并发处理请求，这提高了性能，但也带来了新的挑战，如请求在各Region间的平衡等。

本项目分为3个部分：

1. 为Raft算法实现成员变更和领导权变更
2. 在raftstore上实现配置变更和Region分裂
3. 引入调度器

## Part A

在这部分中，你将为基础Raft算法实现成员变更和领导权变更，这些功能是后两部分所需的。成员变更（即配置变更）用于向Raft组添加或移除对等节点，这会改变Raft组的仲裁数，所以要小心。领导权变更（即领导权转移）用于将领导权转移到另一个对等节点，这对平衡非常有用。

### 代码

你需要修改的代码主要在`raft/raft.go`和`raft/rawnode.go`中，也可以查看`proto/proto/eraft.proto`了解需要处理的新消息类型。配置变更和领导权转移都由上层应用触发，所以你可能想从`raft/rawnode.go`开始。

### 实现领导权转移

要实现领导权转移，我们引入两个新的消息类型：`MsgTransferLeader`和`MsgTimeoutNow`。要转移领导权，你需要先在当前领导者上调用`raft.Raft.Step`并传入`MsgTransferLeader`消息。为了确保转移成功，当前领导者应该首先检查转移目标的资格，例如：转移目标的日志是否是最新的等。如果转移目标不符合条件，当前领导者可以选择中止转移或帮助转移目标。由于中止没有帮助，我们选择帮助转移目标。如果转移目标的日志不是最新的，当前领导者应该向转移目标发送`MsgAppend`消息，并停止接受新的提议，以防止循环。所以如果转移目标符合条件（或在当前领导者的帮助后），领导者应该立即向转移目标发送`MsgTimeoutNow`消息。转移目标收到`MsgTimeoutNow`消息后，应该立即开始新的选举，不管其选举超时如何。由于转移目标有更高的任期和最新的日志，它有很大的机会击败当前领导者并成为新的领导者。

### 实现配置变更

这里实现的配置变更算法不是扩展Raft论文中提到的联合共识算法（可以一次添加和/或移除任意对等节点），而是只能一次添加或移除一个对等节点，这更简单易于推理。此外，配置变更从调用领导者的`raft.RawNode.ProposeConfChange`开始，它会提议一个条目，其`pb.Entry.EntryType`设置为`EntryConfChange`，`pb.Entry.Data`设置为输入的`pb.ConfChange`。当类型为`EntryConfChange`的条目被提交时，你必须通过`RawNode.ApplyConfChange`应用它，传入条目中的`pb.ConfChange`，只有这样你才能根据`pb.ConfChange`通过`raft.Raft.addNode`和`raft.Raft.removeNode`向这个Raft节点添加或移除对等节点。

> 提示：
>
> - `MsgTransferLeader`消息是本地消息，不来自网络
> - 将`MsgTransferLeader`消息的`Message.from`设置为转移目标
> - 要立即开始新的选举，可以调用`Raft.Step`并传入`MsgHup`消息
> - 调用`pb.ConfChange.Marshal`获取`pb.ConfChange`的字节表示，并将其放入`pb.Entry.Data`

## Part B

由于Raft模块现在支持成员变更和领导权变更，在这部分中你需要基于Part A为TinyKV支持这些管理命令。如你在`proto/proto/raft_cmdpb.proto`中看到的，有四种类型的管理命令：

- CompactLog（已在project 2 part C中实现）
- TransferLeader
- ChangePeer
- Split

`TransferLeader`和`ChangePeer`是基于Raft对领导权变更和成员变更支持的命令。这些将被用作平衡调度器的基本操作步骤。`Split`将一个Region分裂成两个Region，这是多Raft的基础。你将逐步实现它们。

### 代码

所有更改都基于project2的实现，所以你需要修改的代码主要在`kv/raftstore/peer_msg_handler.go`和`kv/raftstore/peer.go`中。

### 提议转移领导权

这一步相当简单。作为一个Raft命令，`TransferLeader`将被提议为一个Raft条目。但`TransferLeader`实际上是一个不需要复制到其他对等节点的操作，所以你只需要调用`RawNode`的`TransferLeader()`方法，而不是`Propose()`方法。

### 在raftstore中实现配置变更

配置变更有两种不同的类型：`AddNode`和`RemoveNode`。顾名思义，它向Region添加或从Region移除一个对等节点。要实现配置变更，你应该首先学习`RegionEpoch`的术语。`RegionEpoch`是`metapb.Region`元信息的一部分。当Region添加或移除对等节点或分裂时，Region的epoch已改变。RegionEpoch的`conf_ver`在ConfChange期间增加，而`version`在分裂期间增加。它将用于在网络隔离下保证最新的Region信息，防止一个Region中出现两个领导者。

你需要使raftstore支持处理配置变更命令。过程如下：

1. 通过`ProposeConfChange`提议配置变更管理命令
2. 日志被提交后，更改`RegionLocalState`，包括`Region`中的`RegionEpoch`和`Peers`
3. 调用`raft.RawNode`的`ApplyConfChange()`

> 提示：
>
> - 对于执行`AddNode`，新添加的对等节点将由领导者的心跳创建，检查`storeWorker`中的`maybeCreatePeer()`。此时，这个对等节点未初始化，我们对其Region的任何信息都不知道，所以我们用0初始化其`Log Term`和`Index`。领导者随后会知道这个追随者没有数据（存在从0到5的日志间隙），它将直接向这个追随者发送快照。
> - 对于执行`RemoveNode`，你应该显式调用`destroyPeer()`来停止Raft模块。销毁逻辑已为你提供。
> - 不要忘记更新`GlobalContext`的`storeMeta`中的Region状态
> - 测试代码会多次调度同一配置变更的命令，直到配置变更被应用，所以你需要考虑如何忽略同一配置变更的重复命令。

### 在raftstore中实现Region分裂

![raft_group](imgs/keyspace.png)

为了支持多Raft，系统执行数据分片，使每个Raft组只存储一部分数据。哈希和范围是常用的数据分片方法。TinyKV使用范围，主要原因是范围可以更好地聚合具有相同前缀的键，这便于扫描等操作。此外，范围在分裂方面表现更好。通常，它只涉及元数据修改，无需移动数据。

``` protobuf
message Region {
 uint64 id = 1;
 // Region键范围 [start_key, end_key)。
 bytes start_key = 2;
 bytes end_key = 3;
 RegionEpoch region_epoch = 4;
 repeated Peer peers = 5
}
```

让我们重新审视Region定义，它包括两个字段`start_key`和`end_key`来指示Region负责的数据范围。所以分裂是支持多Raft的关键步骤。最初，只有一个Region，范围为["", "")。你可以将键空间视为一个循环，所以["", "")代表整个空间。随着数据的写入，分裂检查器每`cfg.SplitRegionCheckTickInterval`检查一次Region大小，如果可能的话生成一个分裂键来将Region切成两部分。你可以检查`kv/raftstore/runner/split_check.go`中的逻辑。分裂键将被包装为`MsgSplitRegion`，由`onPrepareSplitRegion()`处理。

为了确保新创建的Region和对等节点的ID是唯一的，ID由调度器分配。这也已提供，所以你不必实现它。`onPrepareSplitRegion()`实际上为pd worker调度一个任务，以向调度器请求ID。在从调度器收到响应后，制作一个分裂管理命令，参见`kv/raftstore/runner/scheduler_task.go`中的`onAskSplit()`。

所以你的任务是实现处理分裂管理命令的过程，就像配置变更一样。提供的框架支持多Raft，参见`kv/raftstore/router.go`。当一个Region分裂成两个Region时，其中一个Region将继承分裂前的元数据，只修改其范围和RegionEpoch，而另一个将创建相关的元信息。

> 提示：
>
> - 这个新创建的Region对应的对等节点应该通过`createPeer()`创建，并注册到`router.regions`。Region的信息应该插入到`ctx.StoreMeta`中的`regionRanges`。
> - 对于网络隔离下的Region分裂情况，要应用的快照可能与现有Region的范围重叠。检查逻辑在`kv/raftstore/peer_msg_handler.go`中的`checkSnapshot()`。实现时请记住这一点，并小心处理这种情况。
> - 使用`engine_util.ExceedEndKey()`与Region的end key比较。因为当end key等于""时，任何键都将等于或大于""。
> - 需要考虑更多错误：`ErrRegionNotFound`、`ErrKeyNotInRegion`、`ErrEpochNotMatch`。

## Part C

如我们上面所述，KV存储中的所有数据被分成几个Region，每个Region包含多个副本。一个问题出现了：我们应该在哪里放置每个副本？我们如何为副本找到最佳位置？谁发送之前的AddPeer和RemovePeer命令？调度器承担这个责任。

为了做出明智的决定，调度器应该拥有关于整个集群的一些信息。它应该知道每个Region在哪里。它应该知道它们有多少键。它应该知道它们有多大……为了获得相关信息，调度器要求每个Region定期向调度器发送心跳请求。你可以在`/proto/proto/schedulerpb.proto`中找到心跳请求结构`RegionHeartbeatRequest`。收到心跳后，调度器将更新本地Region信息。

同时，调度器定期检查Region信息，以找出TinyKV集群中是否存在不平衡。例如，如果任何存储包含太多Region，应该将Region从它移动到其他存储。这些命令将作为相应Region心跳请求的响应被选中。

在这部分中，你需要为调度器实现上述两个功能。按照我们的指南和框架，这不会太困难。

### 代码

你需要修改的代码主要在`scheduler/server/cluster.go`和`scheduler/server/schedulers/balance_region.go`中。如上所述，当调度器收到Region心跳时，它将首先更新其本地Region信息。然后它将检查是否有针对这个Region的待处理命令。如果有，它将作为响应发送回去。

你只需要实现`processRegionHeartbeat`函数，调度器在其中更新本地信息；以及balance-region调度器的`Schedule`函数，调度器在其中扫描存储并确定是否存在不平衡以及应该移动哪个Region。

### 收集Region心跳

如你所见，`processRegionHeartbeat`函数的唯一参数是regionInfo。它包含发送此心跳的Region的信息。调度器需要做的就是更新本地Region记录。但它应该为每个心跳更新这些记录吗？

绝对不是！有两个原因。一是当这个Region没有发生变化时，可以跳过更新。更重要的是，调度器不能信任每个心跳。特别是，如果集群在某个部分有分区，关于某些节点的信息可能是错误的。

例如，某些Region在分裂后重新发起选举和分裂，但另一批隔离的节点仍然通过心跳向调度器发送过时的信息。所以对于一个Region，两个节点中的任何一个都可能说它是领导者，这意味着调度器不能同时信任它们。

哪一个更可信？调度器应该使用`conf_ver`和`version`来确定它，即`RegionEpoch`。调度器应该首先比较两个节点的Region版本值。如果值相同，调度器比较配置变更版本的值。配置变更版本较大的节点必须拥有更新的信息。

简单来说，你可以按以下方式组织检查例程：

1. 检查本地存储中是否存在相同ID的Region。如果存在，且心跳的`conf_ver`和`version`中至少有一个小于它的，则这个心跳Region是陈旧的

2. 如果不存在，扫描所有与它重叠的Region。心跳的`conf_ver`和`version`应该大于或等于所有这些Region的，否则这个Region是陈旧的

那么调度器如何确定它是否可以跳过这个更新呢？我们可以列出一些简单的条件：

* 如果新的`version`或`conf_ver`大于原始的，则不能跳过

* 如果领导者改变了，则不能跳过

* 如果新的或原始的有待处理对等节点，则不能跳过

* 如果ApproximateSize改变了，则不能跳过

* ……

别担心。你不需要找到严格的充要条件。冗余更新不会影响正确性。

如果调度器根据这个心跳确定更新本地存储，有两件事它应该更新：Region树和存储状态。你可以使用`RaftCluster.core.PutRegion`更新Region树，使用`RaftCluster.core.UpdateStoreStatus`更新相关存储的状态（如领导者数量、Region数量、待处理对等节点数量……）。

### 实现Region平衡调度器

调度器中可以运行许多不同类型的调度器，例如balance-region调度器和balance-leader调度器。本学习材料将重点关注balance-region调度器。

每个调度器都应该实现Scheduler接口，你可以在`/scheduler/server/schedule/scheduler.go`中找到它。调度器将使用`GetMinInterval`的返回值作为定期运行`Schedule`方法的默认间隔。如果它返回null（经过几次重试），调度器将使用`GetNextInterval`来增加间隔。通过定义`GetNextInterval`，你可以定义间隔如何增加。如果它返回一个操作符，调度器将这些操作符作为相关Region下一个心跳的响应分派。

调度器接口的核心部分是`Schedule`方法。这个方法的返回值是`Operator`，它包含多个步骤，如`AddPeer`和`RemovePeer`。例如，`MovePeer`可能包含`AddPeer`、`transferLeader`和`RemovePeer`，这些你已在前面部分实现过。以下图中的第一个RaftGroup为例。调度器尝试将对等节点从第三个存储移动到第四个。首先，它应该为第四个存储`AddPeer`。然后它检查第三个是否是领导者，发现不是，所以不需要`transferLeader`。然后它移除第三个存储中的对等节点。

你可以使用`scheduler/server/schedule/operator`包中的`CreateMovePeerOperator`函数来创建`MovePeer`操作符。

![balance](imgs/balance1.png)

![balance](imgs/balance2.png)

在这部分中，你只需要实现`scheduler/server/schedulers/balance_region.go`中的`Schedule`方法。这个调度器避免一个存储中有太多Region。首先，调度器将选择所有合适的存储。然后根据它们的Region大小对它们进行排序。然后调度器尝试从Region大小最大的存储中找到要移动的Region。

调度器将尝试在存储中找到最适合移动的Region。首先，它将尝试选择一个待处理Region，因为待处理可能意味着磁盘过载。如果没有待处理Region，它将尝试找到一个追随者Region。如果它仍然无法选出一个Region，它将尝试选择领导者Region。最后，它将选出要移动的Region，或者调度器将尝试下一个Region大小较小的存储，直到所有存储都被尝试过。

选出一个Region要移动后，调度器将选择一个存储作为目标。实际上，调度器将选择Region大小最小的存储。然后调度器将通过检查原始存储和目标存储的Region大小差异来判断这个移动是否有价值。如果差异足够大，调度器应该在目标存储上分配一个新对等节点并创建一个移动对等节点操作符。

如你可能已注意到的，上述例程只是一个粗略的过程。许多问题仍然存在：

* 哪些存储适合移动？

简而言之，合适的存储应该是启动的，且停机时间不能超过集群的`MaxStoreDownTime`，你可以通过`cluster.GetMaxStoreDownTime()`获得。

* 如何选择Region？

调度器框架提供三种方法来获取Region。`GetPendingRegionsWithLock`、`GetFollowersWithLock`和`GetLeadersWithLock`。调度器可以从它们获取相关Region。然后你可以选择一个随机Region。

* 如何判断这个操作是否有价值？

如果原始和目标存储的Region大小差异太小，在我们从原始存储移动Region到目标存储后，调度器可能想下次再移动回来。所以我们必须确保差异必须大于Region近似大小的两倍，这确保了移动后，目标存储的Region大小仍然小于原始存储。

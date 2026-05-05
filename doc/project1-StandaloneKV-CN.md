# 项目1 独立KV存储

在这个项目中，你将构建一个支持列族的独立键值存储 [gRPC](https://grpc.io/docs/guides/) 服务。独立意味着只有单个节点，不是分布式系统。[列族](https://en.wikipedia.org/wiki/Standard_column_family)（下面简称CF）是一个类似于键命名空间的概念，即同一个键在不同列族中的值是不同的。你可以简单地将多个列族看作是分离的小型数据库。它用于支持项目4中的事务模型，你将在那时了解为什么TinyKV需要CF的支持。

该服务支持四种基本操作：Put/Delete/Get/Scan。它维护一个简单的键值对数据库。键和值都是字符串。`Put` 替换指定CF中特定键的值，`Delete` 删除指定CF中键的值，`Get` 获取指定CF中键的当前值，`Scan` 获取指定CF中一系列键的当前值。

该项目可以分为2个步骤：

1. 实现独立存储引擎
2. 实现原始键值服务处理程序

### 代码

`gRPC` 服务在 `kv/main.go` 中初始化，它包含一个 `tinykv.Server`，提供一个名为 `TinyKv` 的 `gRPC` 服务。它由 [protocol-buffer](https://developers.google.com/protocol-buffers) 在 `proto/proto/tinykvpb.proto` 中定义，rpc请求和响应的详细信息在 `proto/proto/kvrpcpb.proto` 中定义。

通常，你不需要修改proto文件，因为所有必要的字段都已为你定义。但如果你仍然需要修改，可以修改proto文件并运行 `make proto` 来更新 `proto/pkg/xxx/xxx.pb.go` 中相关生成的go代码。

此外，`Server` 依赖于一个 `Storage`，这是一个你需要实现的接口，位于 `kv/storage/standalone_storage/standalone_storage.go`。一旦在 `StandaloneStorage` 中实现了 `Storage` 接口，你就可以用它实现 `Server` 的原始键值服务。

#### 实现独立存储引擎

第一个任务是实现 [badger](https://github.com/dgraph-io/badger) 键值API的包装器。gRPC服务器的服务依赖于在 `kv/storage/storage.go` 中定义的 `Storage`。在这个上下文中，独立存储引擎只是badger键值API的包装器，由两个方法提供：

``` go
type Storage interface {
    // 其他内容
    Write(ctx *kvrpcpb.Context, batch []Modify) error
    Reader(ctx *kvrpcpb.Context) (StorageReader, error)
}
```

`Write` 应该提供一种方式来对内部状态（在这种情况下是badger实例）应用一系列修改。

`Reader` 应该返回一个 `StorageReader`，支持在快照上进行键值的点查询和扫描操作。

现在你不需要考虑 `kvrpcpb.Context`，它在后续项目中使用。

> 提示：
>
> - 你应该使用 [badger.Txn](https://godoc.org/github.com/dgraph-io/badger#Txn) 来实现 `Reader` 函数，因为badger提供的事务处理程序可以提供键值的一致快照。
> - Badger不支持列族。engine_util包（`kv/util/engine_util`）通过向键添加前缀来模拟列族。例如，属于特定列族 `cf` 的键 `key` 存储为 `${cf}_${key}`。它包装了 `badger` 以提供带CF的操作，并提供许多有用的辅助函数。所以你应该通过 `engine_util` 提供的方法进行所有读写操作。请阅读 `util/engine_util/doc.go` 了解更多。
> - TinyKV使用原始版本badger的分支，有一些修复，所以只需使用 `github.com/Connor1996/badger` 而不是 `github.com/dgraph-io/badger`。
> - 不要忘记为badger.Txn调用 `Discard()`，并在丢弃前关闭所有迭代器。

#### 实现服务处理程序

这个项目的最后一步是使用实现的存储引擎来构建原始键值服务处理程序，包括RawGet/RawScan/RawPut/RawDelete。处理程序已为你定义，你只需要在 `kv/server/raw_api.go` 中填写实现。完成后，记得运行 `make project1` 来通过测试套件。

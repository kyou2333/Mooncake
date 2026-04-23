# Mooncake 使用 SSD 作为 Segment 时的完整流程梳理

本文从当前仓库实现出发，梳理 Mooncake 在启用 SSD offload 时的完整使用流程，重点回答：

1. 初始化时都做了什么；
2. 需要注册哪些信息、分别注册到哪里；
3. 后续 `put/get` 是怎么走的；
4. DRAM 和 SSD 之间“换出/换入”到底是谁控制、谁执行；
5. `MountSegment`、`MountLocalDiskSegment`、是否向 master 注册之间的关系。

本文讨论的是当前仓库里的 **Mooncake Store + Real Client + SSD offload** 实现，而不是上层系统自行做的预取/分层缓存策略。

## 1. 先给结论

如果把“SSD 作为 segment”说得更精确一些，当前实现其实不是把 SSD 当成和 DRAM 完全同构的普通 `Segment` 来用，而是引入了一条单独的 **local disk segment / local disk replica** 路径：

- DRAM 资源通过普通 `MountSegment(...)` 挂到 master，参与对象写入分配；
- SSD offload 能力通过 `MountLocalDiskSegment(...)` 挂到 master，告诉 master“这个 client 具备本地磁盘副本能力，并维护一个待 offload 队列”；
- 真正落到 SSD 之后，对象在 master 元数据里表现为 `LOCAL_DISK` 副本，而不是普通内存副本；
- 读取时如果对象只剩 `LOCAL_DISK` 副本，请求方会去对应 real client 拉取 SSD 数据，再通过 Transfer Engine 直接传回自己的目标 buffer；
- 当前代码里没有看到“SSD 命中后自动重新注册一个 DRAM 副本”的后台 promote 机制，所以这里更像 **SSD fallback read**，不是“自动换入回 DRAM 池”。

## 2. 关键对象和术语

### 2.1 两类“segment”

当前实现里需要区分两类概念：

- **普通内存 segment**
  - 由 `Client::MountSegment(...)` / `MasterClient::MountSegment(...)` / `MasterService::MountSegment(...)` 这一条链路注册到 master。
  - 进入 `SegmentManager::mounted_segments_`，带 allocator，可参与内存副本分配。
- **local disk segment**
  - 由 `Client::MountLocalDiskSegment(...)` / `MasterClient::MountLocalDiskSegment(...)` / `MasterService::MountLocalDiskSegment(...)` 这一条链路注册到 master。
  - 进入 `SegmentManager::client_local_disk_segment_`，不带普通内存 allocator，主要承载：
    - 这个 client 是否启用 offloading；
    - 这个 client 当前有哪些 key 等待被 offload 到本地磁盘。

对应代码：

- `mooncake-store/include/master_client.h`
- `mooncake-store/src/client_service.cpp`
- `mooncake-store/src/master_service.cpp`
- `mooncake-store/src/segment.cpp`

### 2.2 三类副本

`ReplicaType` 有三种：

- `MEMORY`
- `DISK`
- `LOCAL_DISK`

其中 SSD offload 主路径最关键的是 `LOCAL_DISK`：

- `DISK` 更接近“直接写到磁盘后端”的路径；
- `LOCAL_DISK` 表示“某个 client 本地 SSD 上有这个对象”。

定义见 [replica.h](/home/a/Desktop/Mooncake/mooncake-store/include/replica.h:24)。

## 3. 初始化阶段：系统先建立哪些能力

## 3.1 Master 侧

master 要先启用 offload 能力：

- 启动参数或配置里开启 `enable_offload`
- master 内部会允许 `MountLocalDiskSegment`、维护 offloading queue，并在 `PutEnd` 后尝试把已完成对象加入待 offload 队列

相关实现：

- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:2083)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:902)

## 3.2 Real Client 侧

real client 在 `setup_internal(...)` 里会做几件事：

1. 创建 `Client`
2. 注册本地发送/接收 buffer 给 TE
3. 如果 `global_segment_size > 0`，把 DRAM global segment 挂到 master
4. 如果启用了 SSD offload：
   - 启动 offload RPC server
   - 创建 `FileStorage`
   - 调用 `FileStorage::Init()`

相关实现：

- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:531)
- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:641)
- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:769)
- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:798)

## 3.3 FileStorage 初始化时又做了什么

`FileStorage::Init()` 是 SSD 路径真正成形的地方。它依次做：

1. 注册一块本地 client buffer，用于后续 SSD 读出后的中转；
2. 初始化具体 storage backend；
3. 调 `IsEnableOffloading()` 决定当前后端是否还能继续接收 offload；
4. 调 `client_->MountLocalDiskSegment(enable_offloading_)`；
5. 扫描已有 SSD 元数据，把历史已落盘对象通过 `NotifyOffloadSuccess(...)` 重新上报给 master；
6. 启动 heartbeat 线程，周期性向 master 要“待 offload 对象列表”；
7. 启动 client buffer GC 线程。

这一步非常关键，因为它说明：

- SSD 能力不是纯本地的；
- real client 会把“我有本地 SSD 能力”以及“我盘上已经有哪些对象”同步给 master。

相关实现：

- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:196)
- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:235)
- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:243)

## 4. 初始化阶段到底注册了哪些信息

## 4.1 注册到 Transfer Engine / metadata backend 的信息

这部分是传输面信息，主要是：

- 本地 endpoint / hostname
- 本地可访问内存窗口
- 普通 DRAM segment 的传输描述

它服务的是“怎么传数据”，不是“哪个 key 在哪里”。

## 4.2 注册到 master 的信息

### A. 普通 DRAM segment 信息

当 `global_segment_size > 0` 时，real client 会调用 `client_->MountSegment(...)`，把 DRAM global segment 注册到 master。这里注册的核心信息是：

- segment identity
- segment name / endpoint
- base address / size
- 协议、位置等可用于分配的信息

这些 segment 会进入普通 `mounted_segments_`，可用于内存副本分配。

### B. local disk segment 信息

启用 `FileStorage` 后，real client 会再调用一次 `MountLocalDiskSegment(enable_offloading)`。这里注册的不是普通内存 allocator，而是：

- `client_id`
- 该 client 是否允许继续 offload
- 该 client 持有的本地 offloading queue

实现上它进入的是 `SegmentManager::client_local_disk_segment_`，见：

- [segment.h](/home/a/Desktop/Mooncake/mooncake-store/include/segment.h:44)
- [segment.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/segment.cpp:133)

### C. 已经在 SSD 上的对象信息

`FileStorage::Init()` 扫描本地磁盘已有元数据后，会调用 `NotifyOffloadSuccess(keys, metadatas)`，把这些对象重新告诉 master。这里每个对象至少会上报：

- key
- object size
- `transport_endpoint`

master 收到后会给对象补一个 `LOCAL_DISK` 副本。

相关实现：

- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:243)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:2126)

## 5. 写入流程：从 put 到 DRAM，再到 SSD

## 5.1 应用发起 put

应用调用 `MooncakeDistributedStore.put(...)` 后，主路径仍然是：

1. 数据先进入 real client 本地发送 buffer；
2. client 向 master 发 `PutStart`；
3. master 为对象分配内存副本位置，返回 `Replica::Descriptor`；
4. client 根据 descriptor 把数据写入对应 DRAM 副本；
5. client 调 `PutEnd(key, MEMORY)`。

这一步和不带 SSD 时的主写路径是一致的，SSD 不会替代 DRAM 成为第一落点。

参考：

- [python-mooncake-store-put-flow.md](/home/a/Desktop/Mooncake/docs/source/design/python-mooncake-store-put-flow.md:1)
- [client_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/client_service.cpp:1173)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:890)

## 5.2 PutEnd 之后，master 如何决定“这个对象该不该进 SSD 队列”

`MasterService::PutEnd(...)` 在把副本标记为 `COMPLETE` 之后，如果开启了 `enable_offload_`，会对已完成副本调用 `PushOffloadingQueue(...)`。

`PushOffloadingQueue(...)` 的动作是：

1. 根据 replica 所在 segment name 找到对应 client；
2. 找到这个 client 的 `LocalDiskSegment`；
3. 检查该 client 是否允许 offloading；
4. 把 `key -> object_size` 放进这个 client 的 `offloading_objects` 队列；
5. 同时在 shard 里记录一条 `offloading_task`，并给源副本加 refcnt。

所以控制面上，**是 master 决定“哪个 key 需要进入待 offload 队列”**。

相关实现：

- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:890)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:2170)

## 5.3 real client 什么时候真正把数据写到 SSD

真正落盘不是在 `PutEnd` 同步完成，而是由 `FileStorage` 后台 heartbeat 驱动：

1. `FileStorage::Heartbeat()` 调 `client_->OffloadObjectHeartbeat(enable_offloading_, offloading_objects)`；
2. master 返回这个 client 当前待 offload 的对象集合；
3. `FileStorage::OffloadObjects(...)` 先从本地内存副本把对象数据取出来；
4. 调 storage backend 的 `BatchOffload(...)` 真正写 SSD；
5. 写成功后回调 `NotifyOffloadSuccess(...)` 告诉 master。

相关实现：

- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:477)
- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:323)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:2104)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:2126)

## 5.4 master 收到 offload 成功后会更新什么

`NotifyOffloadSuccess(...)` 会：

1. 清理该 key 的 offloading task；
2. 释放对应源副本引用；
3. 给对象增加或更新一个 `LOCAL_DISK` 副本。

也就是说，master 从这一步开始知道：

- 这个 key 不只是有 memory replica；
- 它还在某个 client 的本地 SSD 上有一个 `LOCAL_DISK` 副本；
- 以后即使内存副本被驱逐，只要 `LOCAL_DISK` 副本还在，也可以读回。

## 6. DRAM -> SSD 的“换出”完整流程

这里建议把“换出”拆成两层看。

### 6.1 控制层：谁决定要换出

控制层由 master 主导：

1. 对象完成写入后，master 尝试把它加入某个 client 的 offloading queue；
2. 内存压力高时，master 的 eviction 线程会驱逐 DRAM 副本；
3. 但在 SSD offload 场景下，前提通常是该对象已经先落到了 `LOCAL_DISK`。

也就是说：

- **是否进入 SSD offload 队列**：master 决定；
- **是否从 DRAM 副本中被 eviction**：还是 master 决定；
- **eviction 能不能发生**：受 lease、pin、是否已有可保留副本等约束。

### 6.2 执行层：谁真正做数据搬运

执行层由拥有 SSD 的 real client / `FileStorage` 完成：

1. 从本地 memory replica 取数据；
2. 调用具体 storage backend 写入 SSD；
3. 成功后回告 master；
4. 如果 backend 自己为了磁盘配额又淘汰了一批旧文件，会调用 `BatchEvictDiskReplica(..., LOCAL_DISK)` 通知 master 清理这些 `LOCAL_DISK` 元数据。

相关实现：

- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:323)
- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:372)
- [master_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/master_service.cpp:1292)

## 7. SSD 读取路径：当前实现里的“换入”到底怎么发生

## 7.1 Get 时先看 master 返回什么副本

读取时，client 会先 `BatchQuery(keys)`，master 返回每个 key 的副本列表。

如果某个 key 当前只剩一个 `LOCAL_DISK` 副本，那么 real client 会走专门的 offload read 路径，而不是普通 memory replica 读取路径。

实现见：

- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:3416)

## 7.2 具体读取动作

对于 `LOCAL_DISK` 副本：

1. 请求方根据 `LocalDiskDescriptor.transport_endpoint` 找到持有该 SSD 副本的 real client；
2. 通过 RPC 调远端 real client 的 `batch_get_offload_object(keys, sizes)`；
3. 远端 real client 调 `FileStorage::BatchGet(...)`，把对象从 SSD 读到自己的本地 offload buffer；
4. 远端返回：
   - `batch_id`
   - 这些对象在远端 offload buffer 中的指针
   - 自己的 `transfer_engine_addr`
5. 请求方再调用 `client_->BatchGetOffloadObject(...)`，通过 TE 发起 `READ`，把这些字节直接从远端 offload buffer 读到本地目标 buffer；
6. 读完后请求方再通知远端 `release_offload_buffer(batch_id)` 释放临时 buffer。

相关实现：

- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:4214)
- [real_client.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/real_client.cpp:4189)
- [file_storage.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/file_storage.cpp:263)
- [client_service.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/client_service.cpp:2274)
- [transfer_task.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/transfer_task.cpp:538)

## 7.3 这算不算“换入回 DRAM”

从当前代码看，**这一步更准确地说是“从 SSD 所在节点读回到请求方 buffer”，而不是“自动把对象重新装回分布式 DRAM 副本池”**。

理由是：

- 读取路径里没有看到新的 `PutStart/PutEnd` 去重建 memory replica；
- 也没有看到读完后自动为该 key 再注册一个新的 `MEMORY` 副本；
- 当前逻辑是把 SSD 数据搬运到本次请求的目标 buffer，然后释放远端临时 buffer。

所以如果用“换入/换出”来描述，当前实现更接近：

- **换出**：DRAM object 被 offload 到某个 client 本地 SSD，并在 master 中留下 `LOCAL_DISK` 元数据；
- **换入**：读 miss 时从 `LOCAL_DISK` 副本所在 client 拉数据到调用方 buffer；
- **不是**：自动 promote 成新的 distributed memory replica。

## 7.4 换入换出时，master 对 key 的描述会不会变

会，但只在“换出”这边明显变化；当前实现的“换入”通常不会改 master 里的副本描述。

### 换出时会变

对一个 key 来说，master 里的 `ObjectMetadata` / replica 描述大致会经历：

1. `PutEnd(MEMORY)` 之后，key 具有 `MEMORY` 副本；
2. `NotifyOffloadSuccess(...)` 之后，master 会给这个 key 增加或更新一个 `LOCAL_DISK` 副本；
3. 后续如果 DRAM eviction 发生，master 会删掉对应 `MEMORY` 副本；
4. 如果最后只剩 `LOCAL_DISK`，那么 master 对这个 key 的描述就变成“磁盘副本仍在、内存副本已经不在”。

也就是说，**换出会改变 master 对 key 的副本集合描述**。

### 换入时通常不变

当前实现里的“换入”本质上是一次 `Get` 触发的 SSD fallback read：

- 从 `LOCAL_DISK` 所在 real client 把对象读到临时 offload buffer；
- 再通过 TE 把字节读回请求方目标 buffer；
- 读完释放远端临时 buffer。

但这一条路径里：

- 没有新的 `PutStart/PutEnd`；
- 没有为该 key 自动重建新的 `MEMORY` 副本；
- 没有看到 master 端把 key 的副本描述从 `LOCAL_DISK` 改回 `MEMORY`。

所以在当前实现下，**换入通常不会改变 master 对 key 的描述**；master 里仍然主要看到那个 `LOCAL_DISK` 副本，只是本次读请求成功把数据读出来了。

## 8. 回答你的两个澄清问题

## 8.1 挂载 SSD Segment 不需要向 master service 注册吗？和 mount segment 有什么联系和区别？

### 结论

**需要向 master 注册。**

但它不是走普通 DRAM 的 `MountSegment(...)`，而是走单独的 `MountLocalDiskSegment(...)`。

### 联系

- 两者本质上都是把“这个 client 持有什么存储资源/能力”告诉 master；
- 都属于控制面注册；
- 都是后续 master 能正确分配、路由和维护元数据的前提。

### 区别

`MountSegment(...)`：

- 面向普通 DRAM segment；
- 注册结果进入 `mounted_segments_`；
- 带 allocator，可参与 `PutStart` 时的内存分配；
- 对象写入主路径直接把数据写到这些 segment。

`MountLocalDiskSegment(...)`：

- 面向本地 SSD offload 能力；
- 注册结果进入 `client_local_disk_segment_`；
- 不参与普通内存分配；
- 主要承载 offloading 开关和待 offload 对象队列；
- 最终承接的是 `LOCAL_DISK` 副本。

所以，“挂载 SSD segment 不需要向 master 注册吗”这个说法如果指的是当前实现里的 SSD offload 路径，答案是：

- **不是不注册；**
- **而是注册到 master 的方式不同，不叫普通 `MountSegment`，而叫 `MountLocalDiskSegment`。**

## 8.2 换入换出是谁控制的？

### 换出（DRAM -> SSD）

分成两层：

- **控制者：master**
  - 在 `PutEnd` 后把对象放进对应 client 的 offloading queue；
  - 在内存压力下决定 DRAM eviction；
  - 维护对象是否已有 `LOCAL_DISK` 副本、是否还能删 DRAM 副本。
- **执行者：持有 SSD 的 real client / FileStorage**
  - 按 heartbeat 拉取待 offload 列表；
  - 从内存读数据并写入 SSD；
  - 成功后再通知 master 更新元数据。

### 换入（SSD -> 请求方 buffer）

当前实现里：

- **控制者：发起 Get 的 client + master 返回的副本元数据**
  - master 不会启动后台“把某对象重新搬回 DRAM”的独立任务；
  - 读请求方根据查询结果发现只有 `LOCAL_DISK` 副本，于是选择 SSD fallback read。
- **执行者：两个 real client + Transfer Engine**
  - 持有 SSD 的 real client 把对象从 SSD 读到本地 offload buffer；
  - 请求方 real client 再通过 TE 把字节读回自己的目标 buffer。

因此当前代码语义下，换入换出并不是“统一由某个单独调度器全自动完成的 page swap”，而是：

- **换出决策偏 master；**
- **换出执行偏 FileStorage；**
- **换入是 Get 请求触发的按需读取，不是后台自动回填。**

## 8.3 SSD 对 master 来说，提供“容量功能”吗

### 结论

**不是普通意义上的“可分配容量池”。**

对 master 来说：

- DRAM segment 是可分配资源池的一部分；
- SSD offload 不是按“segment 容量 -> allocator -> 分配句柄”这一套模型接入的；
- master 不负责在 SSD 上给新对象分配 offset / extent；
- master 更像是在维护“这个 key 是否还有一个 `LOCAL_DISK` 副本，以及这个副本属于哪个 client”。

从代码上也能看出来：

- 普通 `MountSegment(...)` 会进入 `mounted_segments_`，并挂接 allocator；
- `MountLocalDiskSegment(...)` 只是在 `client_local_disk_segment_` 里登记 `client_id -> LocalDiskSegment`；
- `LocalDiskSegment` 本身没有 allocator、没有容量字段、没有位图。

相关定义：

- [segment.h](/home/a/Desktop/Mooncake/mooncake-store/include/segment.h:44)
- [segment.h](/home/a/Desktop/Mooncake/mooncake-store/include/segment.h:319)

### master 真正掌握的 SSD 相关信息是什么

master 这边和 SSD 相关、会进入 key 元数据的，核心是：

- 这个 key 有没有 `LOCAL_DISK` 副本；
- `LOCAL_DISK` 副本属于哪个 `client_id`；
- 通过哪个 `transport_endpoint` 可以联系到持盘 real client；
- 对象大小 `object_size`。

也就是说，master 管的是：

- **副本存在性**
- **副本归属**
- **访问入口**

而不是 SSD 内部物理布局。

## 8.4 master 需要用位图管理 SSD segment 吗

### 结论

**当前实现下不需要。**

原因是 master 根本没有把 SSD 当作一个需要自己做空间切分和分配的 segment allocator 来管。

普通 DRAM segment 之所以需要 allocator / 位图 / offset allocator 这一类机制，是因为 master 要在 `PutStart` 时直接为对象分配内存空间。

而 SSD offload 路径不是这样：

1. master 只负责把 key 放进某个 client 的 offloading queue；
2. 具体写 SSD 时，由该 client 本地的 `storage_backend` 自己决定把对象写到哪里；
3. 写完之后，再把必要的 `StorageObjectMetadata` 回告 master。

所以：

- **master 不负责 SSD 空间切分；**
- **master 不需要 SSD segment bitmap；**
- **SSD 的空间管理在 real client 本地 backend。**

## 8.5 SSD 中的 key 怎么寻址

这件事要分两层：

### A. master 层怎么“找到该去哪个节点拿”

master 对 key 的 SSD 寻址是逻辑寻址，只到这一步：

- key -> `LOCAL_DISK` replica
- `LOCAL_DISK` replica -> `client_id` + `transport_endpoint`

这足够让请求方知道：

- 这个 key 在哪个 real client 的本地 SSD 上；
- 应该向哪个 endpoint 发起 offload read RPC / TE 读取。

### B. real client 本地 backend 怎么“找到磁盘里的具体位置”

这一步由 storage backend 自己完成，不同 backend 的寻址方式不同。

#### `file_per_key_storage_backend`

- 直接把 key 映射成文件路径；
- 读取时通过 `ResolvePathFromKey(...)` 找到文件；
- 本质是 `key -> path`。

相关实现：

- [utils.h](/home/a/Desktop/Mooncake/mooncake-store/include/utils.h:431)
- [storage_backend.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/storage_backend.cpp:1045)

#### `bucket_storage_backend`

- backend 维护 `object_bucket_map_`：
  - `key -> StorageObjectMetadata`
- 其中 `StorageObjectMetadata` 里至少包含：
  - `bucket_id`
  - `offset`
  - `key_size`
  - `data_size`
- 读取时先用 `key` 查 `object_bucket_map_`；
- 再按 `bucket_id` 找到 bucket 文件；
- 然后用 `offset` 在 bucket 文件里定位对象。

相关实现：

- [types.h](/home/a/Desktop/Mooncake/mooncake-store/include/types.h:404)
- [storage_backend.h](/home/a/Desktop/Mooncake/mooncake-store/include/storage_backend.h:970)
- [storage_backend.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/storage_backend.cpp:1385)

#### `offset_allocator_storage_backend`

- backend 维护自己的分片 map：
  - `key -> ObjectEntry(offset, total_size, value_size, allocation_handle)`
- 数据写进一个预分配的大文件；
- 读取时先按 key 查 map，再按 offset 从数据文件里读 record。

相关实现：

- [storage_backend.h](/home/a/Desktop/Mooncake/mooncake-store/include/storage_backend.h:1138)
- [storage_backend.h](/home/a/Desktop/Mooncake/mooncake-store/include/storage_backend.h:1200)
- [storage_backend.cpp](/home/a/Desktop/Mooncake/mooncake-store/src/storage_backend.cpp:2778)

所以总结起来：

- **master 负责 key -> 哪个 client / 哪个 endpoint**
- **backend 负责 key -> SSD 内部 path / bucket_id+offset / file offset**

## 8.6 SSD segment 怎么进行空间管理

### 结论

**不是由 master 管，而是由具体 storage backend 各自管理。**

### `file_per_key_storage_backend`

- 空间单位是单文件；
- 新对象就是新文件；
- 容量控制靠总 key 数 / 总大小限制，以及可选 eviction；
- 没有统一的“segment 位图分配器”。

### `bucket_storage_backend`

- 空间单位是 bucket 文件；
- 多个 key 被打包进一个 bucket；
- backend 自己维护：
  - `object_bucket_map_`
  - `buckets_`
  - `lru_index_`
  - `total_size_`
- 如果配置了 bucket eviction，会先选 bucket，再删除 bucket 文件。

也就是说，它的空间管理模型更像：

- **对象打包**
- **bucket 元数据索引**
- **FIFO/LRU bucket 回收**

而不是 master 级别的 segment bitmap。

### `offset_allocator_storage_backend`

- 空间单位是一个大文件里的 offset range；
- backend 初始化时创建一个本地 `OffsetAllocator`；
- 新对象写入前先在这个大文件中分配一段连续区间；
- 删除/覆盖后由 allocator 回收空间。

这是三种 backend 里最接近“段内位图/offset allocator 管理”的一种，但注意：

- **这个 allocator 也在 backend 本地，不在 master。**

## 8.7 一句话把这部分讲透

如果从 master 的视角看 SSD：

- SSD 不是一个参与 `PutStart` 分配的容量池；
- master 不给 SSD 做 allocator / bitmap；
- master 只知道 key 的 `LOCAL_DISK` 副本在哪里、该找谁读；
- 真正的 SSD 内部寻址和空间管理，全部在 real client 本地的 `storage_backend` 里。

## 9. 把完整流程压缩成一张图

```text
初始化
  real client setup
    -> 注册 TE 本地内存
    -> MountSegment(DRAM) 到 master
    -> FileStorage::Init()
         -> 注册 offload buffer
         -> MountLocalDiskSegment(SSD能力) 到 master
         -> 扫描已有 SSD 元数据并 NotifyOffloadSuccess
         -> 启动 heartbeat

写入
  put(key, value)
    -> PutStart 向 master 申请 MEMORY 副本
    -> 数据写入 DRAM 副本
    -> PutEnd(MEMORY)
    -> master 尝试 PushOffloadingQueue
    -> FileStorage heartbeat 拉到待 offload key
    -> 从本地 memory replica 读数据并写 SSD
    -> NotifyOffloadSuccess
    -> master 增加/更新 LOCAL_DISK 副本

换出
  master eviction / offload 控制面生效
    -> DRAM replica 可能被驱逐
    -> 但 LOCAL_DISK 副本仍保留

读取
  get(key)
    -> BatchQuery 向 master 查副本
    -> 若有 MEMORY 副本：走普通内存读
    -> 若只剩 LOCAL_DISK 副本：
         -> RPC 到持盘 real client
         -> 远端 FileStorage::BatchGet 从 SSD 读到临时 buffer
         -> 本地通过 TE READ 拉回目标 buffer
         -> release_offload_buffer
```

## 10. 最后一句话总结

当前 Mooncake 的 SSD 路径，最准确的理解不是“SSD 和 DRAM 使用完全同一种 segment 注册与调度模型”，而是：

- **DRAM 用普通 `MountSegment`；**
- **SSD offload 用 `MountLocalDiskSegment` + `LOCAL_DISK` 副本；**
- **master 负责控制面决策与元数据；**
- **real client / FileStorage 负责实际落盘与读回；**
- **读取回来的数据是返回给本次请求 buffer，不等于自动重建 DRAM 副本。**

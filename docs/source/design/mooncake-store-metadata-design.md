# Mooncake Store 元数据设计

本文从源码视角说明 Mooncake Store 的元数据设计，重点回答三个问题：

1. Mooncake Store 里到底有哪些“元数据”；
2. key 级对象元数据与 Transfer Engine（TE）segment 元数据分别存什么、由谁维护；
3. 一次 `put(key, value)` 过程中，这两层元数据是如何配合工作的。

本文讨论的主路径是 `MooncakeDistributedStore.put(...)` 对应的 **RealClient + MasterService + Transfer Engine** 成功写入流程。

## 1. 总览

Mooncake Store 不是“只有一套元数据”，而是两层元数据协同：

| 层次 | 谁维护 | 核心索引 | 解决的问题 |
|---|---|---|---|
| 对象元数据（object metadata） | `MasterService` | `key -> ObjectMetadata` | 一个 key 对应哪些副本、状态是否完成、lease/pin 如何管理 |
| 传输元数据（segment metadata） | `TransferMetadata` / TE | `segment name -> SegmentID -> SegmentDesc` | 某个 endpoint/segment 如何被打开、如何执行网络或本地传输 |

可以粗略地把它理解成：

- **对象元数据**回答“这个对象应该写到哪里、现在是否可见”；
- **传输元数据**回答“已经知道目标在哪里之后，具体怎么把字节写过去”。

## 2. 设计目标

Mooncake Store 的元数据设计体现了明显的控制面/数据面分层：

1. **控制面由 Master 负责**
   - 维护 key 的生命周期；
   - 分配副本；
   - 维护 `PROCESSING -> COMPLETE` 状态转换；
   - 在失败时执行 `PutRevoke` 清理。

2. **数据面由 Transfer Engine 负责**
   - 根据目标 endpoint 打开 segment；
   - 根据传输协议和远端内存窗口执行读写；
   - 维护 TE 自己的连接与 segment 描述缓存。

这让 Mooncake Store 本身不需要理解 TE 的全部传输细节，也让 TE 不需要直接理解 key、lease、pin、对象可见性等上层语义。

## 3. 元数据全景图

```mermaid
classDiagram
    class MasterService {
        metadata shards
        processing_keys
    }

    class ObjectMetadata {
        UUID client_id
        time_point put_start_time
        size_t size
        time_point lease_timeout
        optional~time_point~ soft_pin_timeout
        bool hard_pinned
        vector~Replica~ replicas_
    }

    class Replica {
        ReplicaID id
        ReplicaStatus status
        variant data
    }

    class ReplicaDescriptor {
        ReplicaID id
        ReplicaStatus status
        descriptor_variant
    }

    class AllocatedBufferDescriptor {
        uint64_t size_
        uintptr_t buffer_address_
        string protocol_
        string transport_endpoint_
    }

    class TransferMetadata {
        segment_name_to_id_map_
        segment_id_to_desc_map_
        next_segment_id_
    }

    class SegmentDesc {
        string name
        string protocol
        vector devices
        vector buffers
        Topology topology
        int tcp_data_port
    }

    MasterService --> ObjectMetadata : key -> metadata
    ObjectMetadata --> Replica : owns
    ReplicaDescriptor --> AllocatedBufferDescriptor : memory replica carries
    TransferMetadata --> SegmentDesc : caches
```

## 4. 对象元数据：MasterService 维护的 `key -> ObjectMetadata`

### 4.1 存储位置

对象元数据保存在 `MasterService` 的分片 metadata 表中，本质上是：

```text
key -> ObjectMetadata
```

同时还维护一个：

```text
processing_keys
```

用于记录“已经开始 `PutStart`，但尚未对外完整可见”的 key。

### 4.2 关键结构

`ObjectMetadata` 的核心字段可以概括为：

| 字段 | 含义 | 在 put/get 中的作用 |
|---|---|---|
| `client_id` | 发起本次写入的 client | `PutEnd` / `PutRevoke` 时校验是否为合法写入者 |
| `put_start_time` | 本次写入开始时间 | 判断一个长期未完成的 put 是否可丢弃 |
| `size` | 对象 value 总长度 | 表示整个对象大小，不是单个 slice 大小 |
| `lease_timeout` | hard lease 超时 | `Get` 时刷新，避免读取中的对象被删 |
| `soft_pin_timeout` | soft pin 超时 | 控制软固定对象的回收策略 |
| `hard_pinned` | 是否 hard pin | hard pin 对象不允许被驱逐 |
| `replicas_` | 对象副本集合 | 记录副本位置、类型与状态 |

### 4.3 副本元数据

每个对象有若干 `Replica`。对外返回给客户端的是 `Replica::Descriptor`：

| 字段 | 含义 |
|---|---|
| `id` | 副本 ID |
| `status` | 副本状态，如 `PROCESSING`、`COMPLETE` |
| `descriptor_variant` | 具体副本描述，可能是 `MemoryDescriptor`、`DiskDescriptor`、`LocalDiskDescriptor` |

其中内存副本最关键，因为它是 put 主路径的数据目标。它携带：

| 字段 | 含义 |
|---|---|
| `size_` | 目标 buffer 大小 |
| `buffer_address_` | 目标 buffer 地址 |
| `protocol_` | 传输协议 |
| `transport_endpoint_` | 目标 endpoint / segment 名称 |

### 4.4 状态机

对象写入的状态转换大致如下：

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Processing: PutStart
    Processing --> Complete: PutEnd
    Processing --> Absent: PutRevoke / expired discard
    Complete --> Absent: Remove / eviction / clear
```

更具体地说：

- `PutStart`：创建 `ObjectMetadata`，副本先标成 `PROCESSING`；
- `PutEnd`：对应类型的副本被标记为 `COMPLETE`；
- 当对象的所有相关副本都完成后，key 会从 `processing_keys` 中移除；
- 如果写失败，则 `PutRevoke` 清理未完成副本，必要时删除整条对象元数据。

## 5. 传输元数据：Transfer Engine 维护的 segment 元数据

### 5.1 存储位置

TE 的元数据不在 `MasterService` 中，而在 `TransferMetadata` 中维护。它主要有两张缓存表：

| 缓存 | 含义 |
|---|---|
| `segment_name_to_id_map_` | `segment name -> SegmentID` |
| `segment_id_to_desc_map_` | `SegmentID -> SegmentDesc` |

此外还有：

| 字段 | 含义 |
|---|---|
| `next_segment_id_` | 为本地缓存分配新的 `SegmentID` |
| `storage_plugin_` | 用于从 metadata backend 拉取 segment 描述 |

### 5.2 `SegmentDesc` 存什么

`SegmentDesc` 是传输层的“远端内存与连接档案”，典型字段有：

| 字段 | 含义 |
|---|---|
| `name` | segment 名称 |
| `protocol` | 传输协议 |
| `devices` | 设备与网络接口信息 |
| `buffers` | 可访问内存窗口描述 |
| `topology` | 拓扑或优先级信息 |
| `tcp_data_port` | TCP 数据端口 |
| `cxl_name` / `cxl_base_addr` | CXL 相关信息 |
| `rank_info` / `timestamp` | 其他辅助信息 |

### 5.3 它解决什么问题

TE 不关心 key 是否存在，也不关心对象的 lease/pin。它需要解决的是：

1. 某个 `transport_endpoint_` 对应哪个 segment；
2. 这个 segment 如何被打开；
3. 该使用什么 transport backend；
4. 远端内存窗口和连接参数是什么。

因此 TE 元数据更接近“传输拓扑和远端内存描述”，不是对象语义的一部分。

## 6. 两层元数据对照表

| 维度 | 对象元数据 | 传输元数据 |
|---|---|---|
| 维护者 | `MasterService` | `TransferMetadata` / TE |
| 主索引 | `key` | `segment name` |
| 核心对象 | `ObjectMetadata` | `SegmentDesc` |
| 生命周期 | 跟随 key / object | 跟随 segment / endpoint |
| 面向谁 | Store 控制面 | TE 数据面 |
| 关心内容 | 副本、状态、lease、pin、writer | 设备、buffer window、协议、拓扑 |
| 典型调用 | `PutStart` / `PutEnd` / `PutRevoke` / `GetReplicaList` | `openSegment` / transport submit |
| 是否决定对象可见性 | 是 | 否 |
| 是否参与实际数据传输 | 间接，提供目标描述 | 直接，执行传输 |

## 7. 一次 put 如何使用这两层元数据

### 7.1 总流程

```mermaid
sequenceDiagram
    participant Py as Python API
    participant RC as RealClient
    participant C as Client
    participant MS as MasterService
    participant TE as Transfer Engine
    participant TM as TransferMetadata

    Py->>RC: put(key, value, config)
    RC->>RC: copy to local buffer + split slices
    RC->>C: Put(key, slices, config)
    C->>MS: PutStart(key, total_length, config)
    MS->>MS: allocate replicas + insert ObjectMetadata
    MS-->>C: Replica::Descriptor list

    loop each memory replica
        C->>TE: submit(replica_descriptor, slices, WRITE)
        TE->>TM: openSegment(transport_endpoint_)
        TM-->>TE: SegmentID / SegmentDesc
        TE-->>C: transfer finished
    end

    C->>MS: PutEnd(key, MEMORY)
    MS->>MS: mark replicas COMPLETE
```

### 7.2 逐步解释

#### 阶段 A：对象分配

客户端调用 `PutStart(key, total_length, config)` 后，MasterService：

1. 校验参数；
2. 检查 key 是否已存在，或是否存在可丢弃的过期未完成写入；
3. 调用分配策略分配若干副本；
4. 生成 `ObjectMetadata`；
5. 将 key 插入 `metadata` 和 `processing_keys`；
6. 返回 `Replica::Descriptor` 给客户端。

在这个阶段，系统只决定“对象应该放到哪里”，还没有真正传数据。

#### 阶段 B：数据传输

客户端拿到内存副本的 `AllocatedBuffer::Descriptor` 后，开始为每个 slice 提交传输：

- `source = slice.ptr`
- `target endpoint = transport_endpoint_`
- `target address = buffer_address_ + offset`
- `length = slice.size`

这一步里，客户端已经知道对象目标副本在哪里，但 TE 仍要执行：

```text
transport_endpoint_ -> SegmentID -> SegmentDesc
```

这是因为 `Replica::Descriptor` 只携带了“对象写入目标”的必要信息，但 TE 还需要自己的 segment 描述来准备实际传输。

#### 阶段 C：提交完成

当所有 memory replica 都写成功后，客户端调用 `PutEnd(key, MEMORY)`：

1. Master 校验 `client_id`；
2. 将对应类型副本状态置为 `COMPLETE`；
3. 若对象的全部相关副本都完成，则把 key 从 `processing_keys` 中删除；
4. 对象正式可见。

如果中间任一步失败，客户端会触发 `PutRevoke`，Master 清理失败写入留下的元数据和副本占位。

## 8. 一个完整例子

假设应用执行：

```python
store.put("user:42:profile", b"abcdef", config)
```

其中：

- `key = "user:42:profile"`
- `value = b"abcdef"`
- `value_length = 6`
- `config.replica_num = 2`

### 8.1 PutStart 后，Master 中的对象元数据

Master 可能分配两个内存副本：

| 副本 | `status` | `transport_endpoint_` | `buffer_address_` | `size_` |
|---|---|---|---|---|
| replica-10 | `PROCESSING` | `node-a-segment` | `0x70000000` | 6 |
| replica-11 | `PROCESSING` | `node-b-segment` | `0x81000000` | 6 |

同时插入对象元数据：

```text
metadata["user:42:profile"] = {
  client_id = C1,
  put_start_time = now,
  size = 6,
  replicas = [replica-10, replica-11],
  lease_timeout = default,
  soft_pin_timeout = null,
  hard_pinned = false
}

processing_keys = {"user:42:profile"}
```

### 8.2 传输阶段，TE 中的 segment 元数据

客户端开始写 `replica-10` 时，会根据：

```text
transport_endpoint_ = "node-a-segment"
buffer_address_ = 0x70000000
```

调用：

```text
openSegment("node-a-segment")
```

如果本地缓存命中，则可能已经存在：

| name | SegmentID | desc |
|---|---|---|
| `node-a-segment` | 1 | `SegmentDesc(...)` |
| `node-b-segment` | 2 | `SegmentDesc(...)` |

如果缓存未命中，TE 会从 metadata backend 拉取 `SegmentDesc`，再放入缓存。

### 8.3 PutEnd 后，对象变为可见

两个内存副本都传输完成后，客户端调用：

```text
PutEnd("user:42:profile", MEMORY)
```

此时 Master 将对象元数据更新为：

| 副本 | `status` |
|---|---|
| replica-10 | `COMPLETE` |
| replica-11 | `COMPLETE` |

并将该 key 从 `processing_keys` 中移除。之后 `Get("user:42:profile")` 才会把它视为一个完整对象。

## 9. 为什么看起来有“重复元数据”

很多人在第一次读代码时，会产生一个自然疑问：

> `Replica::Descriptor` 里已经包含了 `transport_endpoint_`、`buffer_address_`、`protocol_`，为什么 TE 还要再查一次 segment 元数据？

答案是：**两者不在同一抽象层。**

### 9.1 `Replica::Descriptor` 提供的是对象写入目标

它解决的是：

- 这个 key 的副本被放到哪里；
- 目标地址是什么；
- 副本当前处于什么状态。

这仍然属于“对象放置结果”。

### 9.2 `SegmentDesc` 提供的是传输执行上下文

它解决的是：

- 这个 endpoint 对应哪个 segment；
- 该 segment 具体如何连接；
- 远端 buffer window、设备、端口、协议细节是什么；
- TE 如何复用本地 `SegmentID` 和连接缓存。

因此，TE 的查元数据不是再次做对象定位，而是在做：

```text
endpoint -> transport-ready segment context
```

### 9.3 这意味着什么

所以这个设计既有优点，也有代价：

| 方面 | 说明 |
|---|---|
| 优点 | 对象管理与传输执行解耦，Master 不必承载 TE 全部细节 |
| 优点 | TE 可以独立缓存和优化 segment 描述 |
| 代价 | `transport_endpoint_` 同时出现在两层设计中，容易让人感觉重复 |
| 代价 | 读代码时需要先分清“对象元数据”和“传输元数据”两个语义层次 |

## 10. 总结

Mooncake Store 的元数据设计可以概括为一句话：

> **MasterService 维护对象级真相，Transfer Engine 维护传输级真相。**

进一步展开就是：

1. `MasterService` 维护 `key -> ObjectMetadata`，决定对象的副本布局、写入状态、lease、pin 和可见性；
2. `Transfer Engine` 维护 `segment name -> SegmentDesc`，决定一个 endpoint 背后的传输细节和远端内存访问方式；
3. 一次 `put` 的正确性依赖这两层元数据共同完成：
   - `PutStart` 先创建对象元数据并分配副本；
   - 客户端拿到副本目标后，通过 TE 查询/复用 segment 元数据完成真实数据写入；
   - `PutEnd` 再把对象状态提交为可见。

因此，如果只看 `Replica::Descriptor`，会觉得 TE 的查询像是“重复”；但从系统分层角度看，这其实是 **对象控制面** 与 **传输数据面** 之间的边界体现。

## 11. 相关代码位置

- 对象元数据定义：`mooncake-store/include/master_service.h`
- 副本与复制配置：`mooncake-store/include/replica.h`
- 内存副本描述：`mooncake-store/include/allocator.h`
- `PutStart` / `PutEnd`：`mooncake-store/src/master_service.cpp`
- TE 提交写入：`mooncake-store/src/transfer_task.cpp`
- TE 打开 segment：`mooncake-transfer-engine/src/transfer_engine_impl.cpp`
- TE segment 缓存：`mooncake-transfer-engine/src/transfer_metadata.cpp`

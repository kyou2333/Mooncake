# Python 调用 Mooncake Store 执行一次 `put(key, value)` 的完整流程

本文按源码调用链梳理 `MooncakeDistributedStore.put(key, value, config)` 的一次完整执行过程，重点说明每一步“做了什么”和“传了什么信息”。

## 1. 范围与前提

- 目标路径：`MooncakeDistributedStore.put(...)`（Python API）。
- 主路径：`setup(...)` 后的 **RealClient** 模式（不是 `setup_dummy(...)`）。
- 语义：返回 `0` 代表成功，负数代表错误码（`to_py_ret` 转换）。

关键代码：

- Python 绑定入口：`mooncake-integration/store/store_py.cpp:2152`
- 返回码转换：`mooncake-store/include/utils.h:23`

## 2. 一次性初始化（put 之前）

`put` 能成功依赖 `setup()` 预先完成的一组状态构建：

1. `RealClient::setup_internal(...)` 创建并持有 `client_`（核心 Client 对象）。
2. 创建 `client_buffer_allocator_`（本地发送缓冲分配器）。
3. 向 Transfer Engine/Metadata 注册本地内存（`RegisterLocalMemory`，非 CXL 情况）。
4. 挂载全局 segment（`MountSegment`）。

关键代码：

- `mooncake-store/src/real_client.cpp:531`
- `mooncake-store/src/real_client.cpp:576`
- `mooncake-store/src/real_client.cpp:636`
- `mooncake-store/src/real_client.cpp:641`
- `mooncake-store/src/real_client.cpp:749`
- `mooncake-store/src/client_service.cpp:545`

## 3. 端到端主流程（成功路径）

下表是一次 `put` 成功路径的完整链路。

| 步骤 | 代码位置 | 做了什么 | 传递的信息 |
|---|---|---|---|
| 1 | `store_py.cpp:2152` | Python `put` 绑定把 `py::buffer` 转为 `py::buffer_info`，释放 GIL，调用 `store_->put(...)` | `key`，`info.ptr`（数据地址），`info.size`（长度），`ReplicateConfig` |
| 2 | `real_client.cpp:1166` | `RealClient::put` 进入计时包装，调用 `put_internal` | `key`，`std::span<const char>`，`config` |
| 3 | `real_client.cpp:1117` | `put_internal` 参数校验；从 `client_buffer_allocator_` 分配缓冲，`memcpy` 拷贝用户数据 | 输入数据被复制到本地发送缓冲（BufferHandle） |
| 4 | `client_buffer.cpp:109` | 将连续缓冲按 `kMaxSliceSize` 切成 `vector<Slice>` | `Slice{ptr,size}` 列表（后续传输最小单元） |
| 5 | `client_service.cpp:1173` | `Client::Put` 组装 `slice_lengths`，必要时改写 CXL 的 `preferred_segment`，向 master 发 `PutStart` | `key`，`slice_lengths`（最终在 master 侧折叠成总长度），`ReplicateConfig` |
| 6 | `master_client.cpp:479` | `MasterClient::PutStart` 把分片长度求和为 `total_slice_length`，发 RPC | `client_id`，`key`，`total_slice_length`，`config` |
| 7 | `master_client.cpp:261` | `invoke_rpc` 通过 client pool 执行 `send_request<ServiceMethod>` | RPC 方法名 + 请求参数；失败映射为 `RPC_FAIL` |
| 8 | `rpc_service.cpp:935` | `WrappedMasterService::PutStart` 进入服务端包装层，调用 `master_service_.PutStart`，并计数指标 | 同上（客户端 ID + key + 长度 + 配置） |
| 9 | `master_service.cpp:834` | `MasterService::PutStart` 校验参数，检查 key 冲突/过期处理，进入分配流程 | `replica_num`，`key`，`slice_length`，`config` |
| 10 | `master_service.cpp:776` | `AllocateAndInsertMetadata` 执行副本分配，并写入 metadata + processing_keys | 返回 `vector<Replica::Descriptor>`（每个副本的目标地址/状态） |
| 11 | `client_service.cpp:1223` | 客户端拿到副本描述后，对每个内存副本执行 `TransferWrite` | `Replica::Descriptor` + 原始 `slices` |
| 12 | `client_service.cpp:2571` | `TransferData` 调用 `transfer_submitter_->submit(...)` 并等待 future | `op_code=WRITE` |
| 13 | `transfer_task.cpp:452` | `TransferSubmitter::submit` 根据副本类型与本地性选策略：`LOCAL_MEMCPY` 或 `TRANSFER_ENGINE` | `AllocatedBuffer::Descriptor`（目标地址、endpoint、大小）+ slices |
| 14 | `transfer_task.cpp:642` | `submitTransferEngineOperation` 构造 `TransferRequest` 数组并提交 TE | `opcode`、`source`、`target_id`、`target_offset`、`length` |
| 15 | `client_service.cpp:1248` | 所有内存副本写完后调用 `PutEnd` 提交元数据状态 | `client_id`，`key`，`ReplicaType::MEMORY` |
| 16 | `master_service.cpp:890` | `PutEnd` 把对应副本从 PROCESSING 标记为 COMPLETE，必要时移出 processing_keys，并刷新 lease/指标 | 元数据最终可见，返回成功 |
| 17 | `utils.h:23` | 返回路径把 `expected<void, ErrorCode>` 转成 Python `int` | 成功 `0`；失败为负错误码 |

## 4. 关键数据在链路中如何流动

### 4.1 用户数据（value）

1. Python buffer 地址 -> `std::span<const char>`（`store_py.cpp:2156`）。
2. 拷贝进 client 本地缓冲（`real_client.cpp:1140`）。
3. 切片成 `Slice`（`client_buffer.cpp:115`），每片不超过 `kMaxSliceSize`（`types.h:335`）。
4. 传输阶段按 slice 顺序写入目标副本地址（`transfer_task.cpp:668` 到 `673`）。

### 4.2 控制面元数据（key/config/副本描述）

1. `PutStart` 请求：`client_id + key + total_slice_length + ReplicateConfig`（`master_client.cpp:490`）。
2. Master 分配后返回 `Replica::Descriptor` 列表（`master_service.cpp:819`）。
3. 描述里包含内存/磁盘副本类型与状态，以及内存副本目标地址信息：
   - `Replica::Descriptor`：`replica.h:369`
   - `AllocatedBuffer::Descriptor`：`allocator.h:66`

### 4.3 状态管理（processing -> complete）

1. `PutStart` 写入 metadata，并把 key 放进 `processing_keys`（`master_service.cpp:825` 到 `830`）。
2. `PutEnd` 标记副本 COMPLETE（`master_service.cpp:907` 到 `911`）。
3. 全部副本 complete 后，从 `processing_keys` 删除（`master_service.cpp:928` 到 `930`）。

## 5. 失败与回滚路径（必须关注）

### 5.1 PutStart 失败

- `OBJECT_ALREADY_EXISTS`：客户端 `Client::Put` 会当作成功返回（幂等语义）（`client_service.cpp:1191` 到 `1194`）。
- `NO_AVAILABLE_HANDLE`：返回空间不足错误（`client_service.cpp:1195` 到 `1202`）。

### 5.2 数据传输失败

- 任一副本 `TransferWrite` 失败，客户端调用 `PutRevoke(key, MEMORY)` 回滚（`client_service.cpp:1226` 到 `1235`）。
- 服务端 `PutRevoke` 会删除对应类型副本，必要时清理整个 metadata（`master_service.cpp:1023` 到 `1035`）。

### 5.3 磁盘副本分支失败（若启用）

- `PutToLocalFile` 失败会对 DISK 副本执行 `PutRevoke`（`client_service.cpp:2538` 到 `2545`）。
- 成功写盘后会单独 `PutEnd(key, DISK)`（`client_service.cpp:2563` 到 `2566`）。

## 6. 关键结构体速查

- `ReplicateConfig`：副本数、pin 策略、倾向 segment（`replica.h:87`）。
- `Slice`：`{ptr,size}`（`types.h:329`）。
- `Replica::Descriptor`：副本类型 + 目标描述 + 状态（`replica.h:369`）。
- `AllocatedBuffer::Descriptor`：`size_ / buffer_address_ / protocol_ / transport_endpoint_`（`allocator.h:66`）。
- `ObjectMetadata`：key 的 owner、put_start_time、lease、replica 集合（`master_service.h:582`）。

## 7. 简化时序图

```mermaid
sequenceDiagram
    participant Py as Python(MooncakeDistributedStore.put)
    participant RB as RealClient
    participant C as Client
    participant MC as MasterClient
    participant WS as WrappedMasterService
    participant MS as MasterService
    participant TE as TransferSubmitter/TransferEngine

    Py->>RB: put(key, buffer, config)
    RB->>RB: allocate local buffer + memcpy + split slices
    RB->>C: Put(key, slices, config)
    C->>MC: PutStart(key, slice_lengths, config)
    MC->>WS: RPC PutStart(client_id,key,total_len,config)
    WS->>MS: PutStart(...)
    MS-->>WS: replicas(descriptors)
    WS-->>MC: replicas
    MC-->>C: replicas
    loop each memory replica
        C->>TE: submit(replica, slices, WRITE)
        TE-->>C: future.get()==OK
    end
    C->>MC: PutEnd(key, MEMORY)
    MC->>WS: RPC PutEnd(client_id,key,MEMORY)
    WS->>MS: PutEnd(...)
    MS-->>Py: success(0)
```

## 8. 结论

一次 Python `put` 本质上是两条链路协同：

1. **控制面**：`PutStart/PutEnd/PutRevoke`（分配、提交、回滚元数据）。
2. **数据面**：基于 `Replica::Descriptor` 把 `Slice` 实际写入目标地址（本地 memcpy 或 TransferEngine）。

只要把这两条线同时看清楚，`put` 的正确性和性能行为就能完整解释。

## 9. 你关心的 3 个问题

### 9.1 `Slice` 是什么？和 `key` 是什么关系？

`Slice` 本质是一个“内存片段描述”：

- 定义：`Slice{ void* ptr, size_t size }`（`types.h:329`）。
- 作用：把一段连续 value 按 `kMaxSliceSize` 切成多个片段（`client_buffer.cpp:115` 到 `125`）。

和 `key` 的关系：

1. **`key` 是对象身份（逻辑名）**，用于 master 上定位对象元数据（副本、lease、状态）。
2. **`Slice` 是对象内容（字节数据）**，是该 key 对应 value 的传输载体。
3. 一次 `put(key, value)` 会形成 `vector<Slice>`；这些 slices 按顺序拼接就是 value。
4. master 的 `PutStart` 不接收每个 slice 的明细，只接收总长度（由客户端把 `slice_lengths` 求和得到）（`master_client.cpp:485` 到 `493`）。

可以理解为：`key` 决定“写到哪一个对象”；`Slice` 决定“写入哪些字节”。

### 9.2 `Replica`（准确说 `Replica::Descriptor`）包含哪些信息？

`PutStart` 返回的是 `std::vector<Replica::Descriptor>`，每个 descriptor 包含：

1. `id`：副本 ID（`replica.h:370`）。
2. `status`：副本状态（PROCESSING/COMPLETE 等，`replica.h:373`）。
3. `descriptor_variant`：三选一的具体副本描述（`replica.h:371`）：
   - `MemoryDescriptor`
   - `DiskDescriptor`
   - `LocalDiskDescriptor`

其中最关键的内存副本 `MemoryDescriptor` 里有 `AllocatedBuffer::Descriptor`，包含：

- `size_`：目标缓冲总大小
- `buffer_address_`：目标缓冲地址（远端地址语义）
- `protocol_`
- `transport_endpoint_`（目标段/节点的网络端点）

见 `allocator.h:66` 到 `72`。

所以可把 Replica 理解为“写入目标清单 + 每个目标的地址/介质/状态”。

### 9.3 客户端拿到副本描述后，给 `transfer_submitter_->submit` 传了什么？TE 还需要查元数据吗？

客户端调用（写路径）：

- `Client::TransferData(...)->transfer_submitter_->submit(replica_descriptor, slices, WRITE)`（`client_service.cpp:2571` 到 `2581`）。

`submit(...)` 实际使用的信息：

1. 来自 `Replica::Descriptor` 的目标信息（memory 情况下）：
   - `transport_endpoint_`
   - `buffer_address_`
   - `size_`
2. 来自 `slices` 的源信息：
   - 每个 slice 的 `ptr`（源地址）和 `size`
3. 操作类型：`op_code = WRITE`

之后 `submitTransferEngineOperation` 会构造 `TransferRequest`：

- `request.opcode`
- `request.source = slice.ptr`
- `request.target_id = openSegment(transport_endpoint_)`
- `request.target_offset = buffer_address_ + offset`
- `request.length = slice.size`

对应代码：`transfer_task.cpp:642` 到 `678`。

关于“TE 是否还要查元数据”：

1. **不会再去查 Mooncake Store master 的对象元数据**（key->replica 那套已经在 `PutStart` 完成）。
2. **会查 TE 自己的 segment 元数据**（端点名到 segment id、segment 描述）：
   - `openSegment` 调 `metadata_->getSegmentID(...)`（`transfer_engine_impl.cpp:436` 到 `444`）。
   - `getSegmentID` 缓存未命中时会通过 TE metadata 插件拉取 segment 描述（可能有网络 I/O，`transfer_metadata.cpp:990` 到 `1004`）。

所以结论是：`submit` 需要的“对象级决策信息”都来自 `Replica::Descriptor`，但 TE 为执行传输仍可能做“传输层 segment 元数据”查询（通常可被缓存）。

#### 9.3.1 你重点关心的：TE 自己的 segment 元数据到底是什么

TE 的 segment 元数据是 `TransferMetadata` 维护的一套“传输拓扑/内存导出描述”，和 master 上的对象元数据是两层不同系统。

核心结构（`transfer_metadata.h`）：

1. `segment_name_to_id_map_`：`segment name -> SegmentID`（`transfer_metadata.h:220`）。
2. `segment_id_to_desc_map_`：`SegmentID -> SegmentDesc`（`transfer_metadata.h:218`）。
3. `next_segment_id_`：给远端 segment 分配本地句柄 ID（`transfer_metadata.h:228`，构造时从 1 开始，`transfer_metadata.cpp:119`）。
4. `storage_plugin_`：连接 etcd/metadata backend 的插件（`transfer_metadata.h:231`，初始化于 `transfer_metadata.cpp:147`）。

也就是说，TE 里“端点名 -> segment id -> segment desc”是本地缓存双索引，不是每次都查远端。

#### 9.3.2 `SegmentDesc` 里到底放了什么

`SegmentDesc`（`transfer_metadata.h:88`）是 TE 可执行传输所需的目标端描述，典型字段包括：

1. `name`：segment 名（通常就是 endpoint 名）。
2. `protocol`：传输协议（如 `tcp/rdma/cxl/...`）。
3. `devices`：设备列表（RDMA/LID/GID 或 UB 的 EID）。
4. `buffers`：可访问内存窗口列表（`addr/length/rkey/lkey/offset/...`，按协议字段不同）。
5. `topology`：优先级矩阵。
6. `tcp_data_port`、`timestamp`、`rank_info` 等附加信息。

你可以把它理解为：“给 TE 一份远端可访问内存与连通方式的完整连接档案”。

#### 9.3.3 一次 put 时，`endpoint -> segment id` 的精确解析链路

以 `submitTransferEngineOperation(...)` 为起点（`transfer_task.cpp:642`）：

1. 输入已经带有 `handle.transport_endpoint_`（来自 master 返回的 `Replica::Descriptor`）。
2. `engine_.openSegment(handle.transport_endpoint_)`（`transfer_task.cpp:650`）。
3. `openSegment` 会先去掉前导 `/`（`transfer_engine_impl.cpp:439` 到 `442`）。
4. 然后调用 `metadata_->getSegmentID(trimmed_name)`（`transfer_engine_impl.cpp:443`）。
5. `getSegmentID` 行为（`transfer_metadata.cpp:990` 到 `1009`）：
   - 先查 `segment_name_to_id_map_` 命中则直接返回 ID。
   - miss 时调用 `getSegmentDesc(segment_name)` 拉取描述（`999`）。
   - 拉取成功后分配 `id = next_segment_id_.fetch_add(1)`。
   - 写回两张表：`name->id` 与 `id->desc`。

信息传递总结：

1. 输入：`transport_endpoint_`（字符串）。
2. 输出：`SegmentID`（TE 内部句柄，后续写入 `TransferRequest.target_id`）。
3. 副作用：可能回源 metadata backend，并填充本地缓存。

#### 9.3.4 `segment id -> segment desc` 在哪一步用到

`submitTransferEngineOperation` 本身只需要 `target_id`，所以它只做 `openSegment/getSegmentID`。

真正执行数据面时（transport worker）会通过 `target_id` 反查描述，例如 `multi_transport.cpp` 和各 transport 实现里大量调用 `metadata_->getSegmentDescByID(target_id)`（例如 `multi_transport.cpp:396`、`422`）。

`getSegmentDescByID` 行为（`transfer_metadata.cpp:963`）：

1. 如果是 `LOCAL_SEGMENT_ID(0)`，直接返回本地描述缓存。
2. 远端 ID 在 `metacache` 关闭或 `force_update=true` 时，会按 `id->name` 再调用 `getSegmentDesc(name)` 回源刷新。
3. 否则走缓存返回。

所以 TE 不是只在 `openSegment` 这一处碰元数据；执行阶段也可能按策略刷新 `SegmentDesc`。

#### 9.3.5 `getSegmentDesc(name)` 回源拿描述时到底查哪里

`getSegmentDesc`（`transfer_metadata.cpp:851`）有两种模式：

1. `P2PHANDSHAKE` 模式：通过 handshake 插件和 peer 交换 metadata（`872` 到 `873`）。
2. 常规模式：`storage_plugin_->get(getFullMetadataKey(segment_name), peer_json)`（`878` 到 `879`）。

常规模式下 key 规则（`transfer_metadata.cpp:157` 到 `171`）：

1. 默认前缀：`mooncake/.../ram/<segment_name>`。
2. 可受 `MC_METADATA_CLUSTER_ID` 影响（`124` 到 `135`）。

这就是 TE “自己的 segment 元数据存储位置/命名空间”。

#### 9.3.6 和 master 元数据的边界（避免混淆）

一次 put 里有两套元数据：

1. master 对象元数据（`key -> replicas/status/lease`）：`PutStart/PutEnd` 阶段使用。
2. TE 传输元数据（`endpoint -> segment id -> SegmentDesc`）：`submit/openSegment/transport` 阶段使用。

结论：

1. TE **不再查询 key 级对象元数据**。
2. TE **会查询/缓存 segment 元数据**，以便把 `target_id + target_offset + length` 翻译成可执行传输。

  可以把这里的元数据分成两层：

1. **key 级对象元数据**：Mooncake Store master 管的，“这个 key 对应的对象有哪些副本、写完了吗、归谁写、lease 是什么”。
2. **segment 元数据**：Transfer Engine 管的，“某个 segment/endpoint 代表哪块可访问内存、怎么连过去、buffer/rkey/device 信息是什么”。

它们不是一回事。`put` 时先用 key 级元数据决定“对象写到哪里”，再用 segment 元数据执行“怎么把字节传过去”。

**key 级对象元数据**

存储位置在 master 内存里，核心是 shard 里的 `metadata` map：

```cpp
key -> ObjectMetadata
```

`ObjectMetadata` 里主要存这些信息：

- `client_id`：谁发起了这次 `PutStart`，后续 `PutEnd` 会校验必须是同一个 client。
- `put_start_time`：写入开始时间，用来判断一个未完成 put 是否过期、可丢弃。
- `size`：对象 value 的总长度，不是每个 slice 的长度。
- `lease_timeout`：硬 lease，读的时候会刷新，避免对象正在被读时被删。
- `soft_pin_timeout`：可选 soft pin，对 vip/软固定对象有用。
- `hard_pinned`：是否 hard pin，hard pin 对象不可驱逐。
- `replicas_`：这个 key 对应的副本列表，每个副本包含类型、状态、具体地址/文件信息。

`put` 过程中这样用：

1. Python 传入 `put(key, value)`。
2. 客户端把 value 切成 slices，但发给 master 的 `PutStart` 只带总长度 `total_slice_length`。
3. Master 在 `PutStart` 里检查 key 是否已存在。
4. 如果不存在，就根据 `ReplicateConfig` 分配副本。
5. Master 创建 `ObjectMetadata(client_id, now, value_length, replicas, soft_pin, hard_pin)`。
6. 插入：

```cpp
metadata[key] = ObjectMetadata(...)
processing_keys.insert(key)
```

7. Master 返回 `Replica::Descriptor` 列表给客户端。
8. 客户端按这些 descriptor 把数据写到目标副本。
9. 写完后调用 `PutEnd(key, MEMORY)`。
10. Master 把对应副本状态从 `PROCESSING` 标成 `COMPLETE`。
11. 如果所有副本都完成，就把 key 从 `processing_keys` 移除，对象正式可见。

这里 `processing_keys` 可以理解为：“这个 key 的元数据已经占位，但数据还没完全写完”。

**Replica 元数据存了什么**

`ObjectMetadata` 里的 `replicas_` 是对象副本列表。客户端拿到的是它的可序列化版本 `Replica::Descriptor`：

```cpp
struct Descriptor {
    ReplicaID id;
    variant<MemoryDescriptor, DiskDescriptor, LocalDiskDescriptor> descriptor_variant;
    ReplicaStatus status;
}
```

对内存副本来说，最关键的是：

```cpp
AllocatedBuffer::Descriptor {
    size_;
    buffer_address_;
    protocol_;
    transport_endpoint_;
}
```

含义是：

- `size_`：目标 buffer 的大小，也就是这个对象副本占用的空间。
- `buffer_address_`：目标 buffer 地址，传输时作为目标 offset/address 基址。
- `protocol_`：传输协议，比如 tcp/rdma/cxl 等。
- `transport_endpoint_`：目标 segment/节点的 endpoint 名称。

这就是客户端后续数据面写入所需的“目标地址清单”。

**segment 元数据**

segment 元数据是 Transfer Engine 的，不是 Store master 的对象元数据。

TE 里维护两张本地缓存表：

```cpp
segment_name_to_id_map_: segment name -> SegmentID
segment_id_to_desc_map_: SegmentID -> SegmentDesc
```

`SegmentDesc` 里主要存：

- `name`：segment 名。
- `protocol`：传输协议。
- `devices`：设备/NIC/RDMA 相关信息。
- `buffers`：可访问内存窗口列表，包含地址、长度、key 等协议相关字段。
- `topology`：拓扑/优先级信息。
- `tcp_data_port`：TCP 数据端口。
- `cxl_name`、`cxl_base_addr`：CXL 场景下使用。
- `timestamp`、`rank_info` 等附加信息。

它回答的问题不是“key 在哪里”，而是“endpoint 对应的远端 segment 怎么访问”。

**put 时 segment 元数据怎么用**

客户端拿到 `Replica::Descriptor` 后，会调用：

```cpp
transfer_submitter_->submit(replica_descriptor, slices, WRITE)
```

对每个 slice 构造传输请求时需要：

- 源地址：`slice.ptr`
- 源长度：`slice.size`
- 目标 endpoint：`buffer_descriptor.transport_endpoint_`
- 目标基址：`buffer_descriptor.buffer_address_`
- 操作：`WRITE`

然后 TE 会做：

```cpp
openSegment(transport_endpoint_)
```

内部流程大概是：

1. 用 `transport_endpoint_` 作为 segment name。
2. 查 `segment_name_to_id_map_`。
3. 如果命中，直接拿 `SegmentID`。
4. 如果没命中，就从 TE metadata backend 拉取 `SegmentDesc`。
5. 分配本地 `SegmentID`。
6. 写入两张缓存表。
7. 用这个 segment 的描述信息真正提交传输。

所以：**TE 不再查 Store master 的 key 元数据，但可能查 TE 自己的 segment 元数据。**

**例子**

假设你执行：

```python
store.put("user:42:profile", b"abcdef", ReplicateConfig(replica_num=2))
```

value 长度是 6。客户端可能形成一个 slice：

```text
Slice(ptr=0x100000, size=6)
```

`PutStart` 发给 master 的核心信息是：

```text
client_id = C1
key = "user:42:profile"
slice_length = 6
config.replica_num = 2
```

Master 分配两个内存副本，比如：

```text
replica 1:
  id = 10
  status = PROCESSING
  size_ = 6
  buffer_address_ = 0x70000000
  protocol_ = "rdma"
  transport_endpoint_ = "node-a-segment"

replica 2:
  id = 11
  status = PROCESSING
  size_ = 6
  buffer_address_ = 0x81000000
  protocol_ = "rdma"
  transport_endpoint_ = "node-b-segment"
```

同时 master 保存 key 级对象元数据：

```text
metadata["user:42:profile"] =
  client_id = C1
  put_start_time = now
  size = 6
  replicas = [replica 10, replica 11]
  lease_timeout = empty/default
  soft_pin_timeout = none
  hard_pinned = false

processing_keys = {"user:42:profile"}
```

客户端收到两个 descriptor 后，对第一个副本写：

```text
source = 0x100000
target segment = "node-a-segment"
target address = 0x70000000
length = 6
opcode = WRITE
```

TE 打开 `"node-a-segment"`：

```text
"node-a-segment" -> SegmentID 1 -> SegmentDesc(...)
```

如果缓存没有，就去 TE metadata 后端拉 `SegmentDesc`，里面有 RDMA 设备、buffer、rkey、端口等信息。然后真正把 `abcdef` 写到远端地址。

两个副本都写完后，客户端调用：

```text
PutEnd("user:42:profile", MEMORY)
```

Master 将两个 memory replica 标成：

```text
status = COMPLETE
```

然后：

```text
processing_keys 删除 "user:42:profile"
```

从这时开始，这个 key 的对象元数据表示对象已经完整可读。
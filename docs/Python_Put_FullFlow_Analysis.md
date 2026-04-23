# Python 调用 Mooncake Store Put 操作完整流程

> 整理日期: 2026-04-23

---

## 目录

1. [整体流程概览](#1-整体流程概览)
2. [Slice 数据结构](#2-slice-数据结构)
3. [数据分片到不同 Segment](#3-数据分片到不同-segment)
4. [preferred_segment 选择策略](#4-preferred_segment-选择策略)
5. [Python 层接口](#5-python-层接口)
6. [C++ Wrapper 层](#6-c-wrapper-层)
7. [Client 层（put_parts）](#7-client-层put_parts)
8. [Client 层（Put）](#8-client-层put)
9. [Master Service 层](#9-master-service-层)
10. [数据传输层](#10-数据传输层)
11. [完整时序图](#11-完整时序图)
12. [元数据变化汇总](#12-元数据变化汇总)
13. [关键代码位置](#13-关键代码位置)

---

## 1. 整体流程概览

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                    Python Put 操作完整流程                                │
├─────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  Python 调用: store.put_tensor("key", tensor)                          │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 1: Python 层 │  提取 tensor 元数据 + 数据指针                     │
│  │ (store_py.cpp)  │  验证 tensor 有效性                                 │
│  └─────────────────┘                                                   │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 2: C++ Wrapper │  调用 store_->put_parts()                     │
│  │ (store_py.cpp:543)│  释放 GIL                                        │
│  └─────────────────┘                                                   │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 3: Client  │  分配本地 buffer                                   │
│  │ (real_client.cpp:704)│ 复制数据到 buffer                          │
│  └─────────────────┘                                                   │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 4: RPC     │  PutStart → 传输数据 → PutEnd                     │
│  │ (client_service.cpp:1021)│                                    │
│  └─────────────────┘                                                   │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 5: Master  │  分配空间 + 更新元数据                           │
│  │ (master_service.cpp)│                                             │
│  └─────────────────┘                                                   │
│       │                                                                 │
│       ▼                                                                 │
│  ┌─────────────────┐                                                   │
│  │ Step 6: Transfer │  通过 TE 传输数据 (RDMA/NVMe)                    │
│  │ (transfer_task.cpp)│                                            │
│  └─────────────────┘                                                   │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Slice 数据结构

### 2.1 Slice 定义

**文件**: `mooncake-store/include/types.h:266`

```cpp
struct Slice {
    void* ptr{nullptr};    // 指向数据的指针
    size_t size{0};     // 数据大小 (bytes)
};
```

**Slice 表示一块连续的内存区域**，包含：
- `ptr`: 数据起始地址
- `size`: 数据大小

### 2.2 为什么需要 Slice

```
一个完整的 K-V Cache 数据可能包含多个不连续的部分：

┌─────────────────────────────────────────────────────────────┐
│                   完整的 K-V 数据                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────┐    ┌─────────────────┐               │
│  │  TensorMetadata │    │   Tensor Data   │               │
│  │  (元数据头)    │    │  (实际数据)     │               │
│  │                │    │                │               │
│  │  - shape      │    │  - float16     │               │
│  │  - dtype     │    │  - float32     │               │
│  │  - ndim     │    │  - int8       │               │
│  └─────────────────┘    └─────────────────┘               │
│        ↓                      ↓                           │
│     Slice[0]             Slice[1]                      │
│                                                             │
└─────────────────────────────────────────────────────────────┘

Python 端传入的 values:
  values[0] = TensorMetadata (sizeof(TensorMetadata) bytes)
  values[1] = tensor_data (tensor_size bytes)

在 C++ 内部会分配连续 buffer，复制数据后变成:
  Slice[0] = {ptr, sizeof(TensorMetadata)}
  Slice[1] = {ptr + offset, tensor_size}
```

---

## 3. 数据分片到不同 Segment

### 3.1 分片的原因

为了**高可用和数据安全**，一个对象可以存储多个副本（replica_num），这些副本默认**分布到不同的 Segment**：

```
例如: replica_num = 3

┌─────────────────────────────────────────────────────────────┐
│              副本分布到不同 Segment                       │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  Slice[0] (数据)                                        │
│      │                                                │
│      ├───▶ Replica[0] ──▶ Segment_0 (node-A)          │
│      │                                                │
│      ├───▶ Replica[1] ──▶ Segment_1 (node-B)          │
│      │                                                │
│      └───▶ Replica[2] ──▶ Segment_2 (node-C)          │
│                                                             │
│  目的：一个节点挂了，其他节点还有数据                      │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 Master 分配逻辑

**文件**: `mooncake-store/src/master_service.cpp:730`

```cpp
auto allocation_result = allocation_strategy_->Allocate(
    allocator_manager, slice_length, replica_num, preferred_segments);

// 实际分配过程 (RandomAllocationStrategy):
// 1. 优先尝试 preferred_segments
// 2. 剩余副本随机分配到其他 segment
// 3. 确保每个副本在不同 segment
```

### 3.3 代码流程

```cpp
// 分配副本
for (i = 0; i < replica_num; i++) {
    // 从 allocator_manager 中选择一个 segment
    // 分配 offset
    // 创建 Replica 对象
    replicas.emplace_back(buffer, ReplicaStatus::PROCESSING);
}

// 每个 Replica 包含:
// - segment_id: 所在段
// - offset: 段内偏移量  
// - status: PROCESSING
```

---

## 4. preferred_segment 选择策略

### 4.1 什么是 preferred_segment

`preferred_segment` 允许用户**指定优先分配到某个 Segment**：

```python
# Python 使用示例
config = mooncake.ReplicateConfig()
config.replica_num = 2
config.preferred_segment = "node-A:12345"  # 优先分配到 node-A

store.put_tensor("key", tensor, config)
```

### 4.2 选择逻辑

**文件**: `mooncake-store/include/allocation_strategy.h:247`

```cpp
// RandomAllocationStrategy::Allocate

// 第一步：优先尝试 preferred_segments
for (auto& preferred_segment : preferred_segments) {
    // 检查是否已使用/排除
    if (excluded_segments.contains(preferred_segment) ||
        used_segments.contains(preferred_segment)) {
        continue;  // 跳过
    }
    
    // 尝试分配
    auto buffer = allocateSingle(allocator_manager, preferred_segment, ...);
    if (buffer) {
        replicas.emplace_back(...);
        used_segments.insert(preferred_segment);
    }
}

// 第二步：如果副本数不够，随机分配其他 segment
while (replicas.size() < replica_num) {
    // 随机选择一个 segment
    auto index = random() % names.size();
    allocateSingle(allocator_manager, names[index], ...);
}
```

### 4.3 选择优先级

| 优先级 | 阶段 | 说明 |
|-------|------|------|
| **1** | 优先段 | 先尝试 `preferred_segments` 列表中的 |
| **2** | 随机段 | 如果不够，随机选择其他段 |
| **3** | 跨节点 | 确保副本在不同 Segment |

### 4.4 配置方式

**文件**: `mooncake-store/include/replica.h:83`

```cpp
struct ReplicateConfig {
    size_t replica_num = 1;                      // 副本数量
    std::string preferred_segment;              // (已废弃) 单个偏好段
    std::vector<std::string> preferred_segments;  // 多个偏好段
    bool with_soft_pin = false;              // 是否软固定
};
```

**两种配置方式**:

```python
# 方式 1: 单个 (向后兼容)
config.preferred_segment = "node-A:12345"

# 方式 2: 多个 (推荐)
config.preferred_segments = ["node-A:12345", "node-B:12345"]
config.replica_num = 3
```

---

## 5. Python 层接口

### 2.1 入口：`store.put_tensor(key, tensor)`

**文件**: `mooncake-integration/store/store_py.cpp:550`

```python
# Python 调用示例
store = mooncake.MooncakeStore(...)
store.put_tensor("llm_cache_key", kv_tensor)
```

**实现的 C++ 函数:**

```cpp
int MooncakeStorePyWrapper::put_tensor(const std::string &key, 
                                      pybind11::object tensor) {
    if (!is_client_initialized() || use_dummy_client_) {
        return to_py_ret(ErrorCode::INVALID_PARAMS);
    }
    return put_tensor_impl(key, tensor, ReplicateConfig{});
}
```

### 2.2 Step 1: 提取 Tensor 信息

**文件**: `mooncake-integration/store/store_py.cpp:65` (extract_tensor_info)

```cpp
// 1. 提取 tensor 的基本信息
info.data_ptr = tensor.attr("data_ptr")().cast<uintptr_t>();    // 数据指针
info.tensor_size = numel * element_size;                   // 数据大小

// 2. 提取 metadata
TensorDtype dtype_enum = get_tensor_dtype(dtype_obj);       // 数据类型
info.metadata.ndim = shape_tuple.size();                  // 维度数
info.metadata.shape[...] = ...;                      // 形状
```

**传递的信息**:

| 信息 | 说明 |
|------|------|
| `data_ptr` | PyTorch tensor 的原始数据指针 |
| `tensor_size` | 数据大小 (bytes) |
| `metadata.dtype` | 数据类型 (float16, float32, etc.) |
| `metadata.ndim` | 维度数 |
| `metadata.shape[]` | 各维度大小 |

### 2.3 Step 2: 构造数据片段

**文件**: `mooncake-integration/store/store_py.cpp:534-539`

```cpp
// 构造两个 span: metadata + tensor data
std::vector<std::span<const char>> values;
values.emplace_back(reinterpret_cast<const char *>(&info.metadata),
                 sizeof(TensorMetadata));    // 元数据
values.emplace_back(reinterpret_cast<const char *>(info.data_ptr),
                 info.tensor_size);         // 实际数据
```

---

## 3. C++ Wrapper 层

### 3.1 put_tensor_impl

**文件**: `mooncake-integration/store/store_py.cpp:528`

```cpp
int put_tensor_impl(const std::string &key, pybind11::object tensor,
                 const ReplicateConfig &config) {
    // 1. 验证 & 提取元数据 (GIL 持有)
    auto info = extract_tensor_info(tensor, key);
    if (!info.valid()) return to_py_ret(ErrorCode::INVALID_PARAMS);

    // 2. 准备数据片段
    std::vector<std::span<const char>> values;
    values.emplace_back(...);  // metadata
    values.emplace_back(...);  // tensor data

    // 3. 释放 GIL，调用 C++ 层
    py::gil_scoped_release release_gil;
    int ret = store_->put_parts(key, values, config);
    
    return ret;
}
```

### 3.2 传递到 store_

`store_` 是 `MooncakeStorePyWrapper` 内部的 `Client` 指针，通过 `pybind11` 暴露。

---

## 4. Client 层（put_parts）

### 4.1 RealClient::put_parts_internal

**文件**: `mooncake-store/src/real_client.cpp:704`

```cpp
tl::expected<void, ErrorCode> RealClient::put_parts_internal(
    const std::string &key, 
    std::vector<std::span<const char>> values,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    
    // 1. 计算总大小
    size_t total_size = 0;
    for (const auto &value : values) {
        total_size += value.size_bytes();
    }

    // 2. 分配本地 buffer
    auto alloc_result = client_buffer_allocator->allocate(total_size);
    if (!alloc_result) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // 3. 复制所有 parts 到连续 buffer
    size_t offset = 0;
    for (const auto &value : values) {
        memcpy(buffer_ptr + offset, value.data(), value.size_bytes());
        offset += value.size_bytes();
    }

    // 4. 转换为 Slice 数组
    std::vector<Slice> slices = split_into_slices(buffer_handle);

    // 5. 调用 Client::Put
    auto put_result = client_->Put(key, slices, config);
    
    return put_result;
}
```

**传递的信息**:

| 参数 | 说明 |
|------|------|
| `key` | 对象的键名 |
| `values` | [metadata, tensor_data] 两个数据块 |
| `config` | 副本配置 (replica_num 等) |

---

## 5. Client 层（Put）

### 5.1 Client::Put

**文件**: `mooncake-store/src/client_service.cpp:1021`

```cpp
tl::expected<void, ErrorCode> Client::Put(const ObjectKey& key,
                                     std::vector<Slice>& slices,
                                     const ReplicateConfig& config) {
    
    // 1. 准备 slice lengths
    std::vector<size_t> slice_lengths;
    for (size_t i = 0; i < slices.size(); ++i) {
        slice_lengths.emplace_back(slices[i].size);
    }

    // ========== Step 1: PutStart ==========
    auto start_result = master_client_.PutStart(key, slice_lengths, config);
    if (!start_result) {
        return tl::unexpected(start_result.error());
    }
    // start_result 包含分配的副本信息列表
    
    // ========== Step 2: 传输数据 ==========
    // 处理磁盘副本 (如果有)
    if (storage_backend_) {
        for (replica : start_result.value()) {
            if (replica.is_disk_replica()) {
                PutToLocalFile(key, slices, disk_descriptor);
            }
        }
    }

    // 处理内存副本 - 实际数据传输
    for (const auto& replica : start_result.value()) {
        if (replica.is_memory_replica()) {
            ErrorCode transfer_err = TransferWrite(replica, slices);
            if (transfer_err != ErrorCode::OK) {
                // 撤销操作
                master_client_.PutRevoke(key, ReplicaType::MEMORY);
                return tl::unexpected(transfer_err);
            }
        }
    }

    // ========== Step 3: PutEnd ==========
    auto end_result = master_client_.PutEnd(key, ReplicaType::MEMORY);
    if (!end_result) {
        return tl::unexpected(end_result.error());
    }

    return {};
}
```

**RPC 调用流程**:

```
Client                                          Master
   │                                               │
   │  PutStart(key, slice_lengths, config)         │
   │───────────────────────────────────────────────>│
   │                                               │
   │  返回 replica_list (segment_id, offset)      │
   │<──────────���─���─────────────────────────────────│
   │                                               │
   │  TransferWrite() 传输数据                    │
   │  (通过 Transfer Engine)                     │
   │                                               │
   │  PutEnd(key)                                 │
   │──────────────────────────────────────────────>│
   │                                               │
   │  返回成功                                    │
   │<──────────────────────────────────────────────│
```

**传递的信息 (PutStart 请求)**:

| 参数 | 说明 |
|------|------|
| `key` | 对象键名 |
| `slice_lengths` | 每个 slice 的大小 |
| `config.replica_num` | 请求的副本数 |
| `config.preferred_segment` | 偏好 segment |
| `client_id` | 客户端 ID (隐式) |

**返回的信息 (PutStart 响应)**:

| 参数 | 说明 |
|------|------|
| `replica_list` | 分配的副本列表 |
| 每个 replica: | |
| - `segment_id` | 存储段 ID |
| - `offset` | 段内偏移 |
| - `status` | PROCESSING |
| - `address` | 目标节点 IP |
| - `port` | 目标节点端口 |

---

## 6. Master Service 层

### 6.1 MasterService::PutStart

**文件**: `mooncake-store/src/master_service.cpp`

```cpp
auto PutStart(const UUID& client_id, const std::string& key,
            const std::vector<size_t>& slice_lengths,
            const ReplicateConfig& config) 
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    
    // 1. 查找对应 shard
    auto shard_id = GetShardId(key);
    
    // 2. 加锁 & 检查 key 是否存在
    if (Exists(key)) {
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    
    // 3. 按策略分配副本
    //    - replica_num: 副本数量
    //    - slice 分布到不同 segment
    //    - 分配 offset
    
    // 4. 创建 ObjectMetadata
    //    - put_start_time
    //    - replicas (status=PROCESSING)
    //    - 放入 processing_keys
    
    // 5. 返回 replica_descriptors
}
```

**Master 端元数据 (PutStart 后)**:

| 字段 | 值 (PutStart 后) |
|------|-----------------|
| `client_id` | 客户端 ID |
| `put_start_time` | 当前时间 |
| `size` | 数据总大小 |
| `lease_timeout` | 无 (等待 PutEnd) |
| `replicas[i].status` | PROCESSING |

### 6.2 MasterService::PutEnd

**文件**: `mooncake-store/src/master_service.cpp`

```cpp
auto PutEnd(const UUID& client_id, const std::string& key,
           ReplicaType replica_type) -> tl::expected<void, ErrorCode> {
    
    // 1. 找到 ObjectMetadata
    auto& metadata = GetMetadata(key);
    
    // 2. 更新 replicas 状态
    for (replica : metadata.replicas_) {
        if (replica types 匹配) {
            replica.status = COMPLETE;
        }
    }
    
    // 3. 设置租约超时
    metadata.lease_timeout = now + default_kv_lease_ttl_;
    
    // 4. 从 processing_keys 移除
    RemoveFromProcessingKeys(key);
}
```

**Master 端元数据 (PutEnd 后)**:

| 字段 | 值 (PutEnd 后) |
|------|-----------------|
| `replicas[i].status` | COMPLETE |
| `lease_timeout` | now + TTL |
| `processing_keys` | 无该 key |

---

## 7. 数据传输层

### 7.1 TransferWrite

**文件**: `mooncake-store/src/client_service.cpp:2135`

```cpp
ErrorCode Client::TransferWrite(const Replica::Descriptor& replica,
                            std::vector<Slice>& slices) {
    return TransferData(replica, slices, TransferRequest::WRITE);
}
```

### 7.2 TransferData

**文件**: `mooncake-store/src/client_service.cpp:2115`

```cpp
ErrorCode Client::TransferData(const Replica::Descriptor& replica,
                              std::vector<Slice>& slices,
                              TransferRequest::OpCode op_code) {
    // 调用 transfer_submitter
    auto future = transfer_submitter_->submit(replica, slices, op_code);
    return future->get();  // 等待完成
}
```

### 7.3 TransferSubmitter::submit

**文件**: `mooncake-store/src/transfer_task.cpp:438`

```cpp
std::optional<TransferFuture> TransferSubmitter::submit(
    const Replica::Descriptor& replica, 
    std::vector<Slice>& slices,
    TransferRequest::OpCode op_code) {
    
    // 1. 选择传输策略
    TransferStrategy strategy = selectStrategy(handle, slices);
    
    switch (strategy) {
        case LOCAL_MEMCPY:
            return submitMemcpyOperation(handle, slices, op_code);
        case TRANSFER_ENGINE:
            return submitTransferEngineOperation(handle, slices, op_code);
    }
}
```

### 7.4 数据传输需要的元数据

当 Transfer Engine 传输数据时，需要以下元数据：

| 信息 | 来源 | 说明 |
|------|------|------|
| **来自 Master 返回**： | | |
| `segment_name` | Replica.segment_id | 远程节点名称 |
| `buffer_address` | Replica.offset | 段内偏移 |
| **来自 Slice**： | | |
| `size` | Slice.size | 数据大小 |
| **从 etcd 查询**： | | |
| `protocol` | SegmentDesc.protocol | rdma/tcp/nvmeof |
| `endpoint` | SegmentDesc.endpoint | IP:Port |
| `rkey` | SegmentDesc.buffers[].rkey | RDMA 远程 key |
| `lid` | SegmentDesc.buffers[].lid | RDMA 本地 ID |

### 7.5 传输元数据结构

```cpp
// transfer_metadata.h:51
struct BufferDesc {
    uintptr_t addr;          // 物理地址
    uint64_t length;       // 长度
    uint32_t rkey;       // RDMA remote key (用于远程访问)
    uint32_t lid;        // RDMA local ID
    uint32_t psn;        // RDMA packet sequence number
};

// transfer_metadata.h:81
struct SegmentDesc {
    std::string name;               // 段名称
    std::string protocol;        // 协议: rdma/tcp/nvmeof/cxl
    std::vector<DeviceDesc> devices;    // 设备信息
    std::vector<BufferDesc> buffers;   // Buffer 列表 (包含 rkey 等)
    int tcp_data_port;         // TCP 数据端口
};
```

### 7.6 详细传输流程

```
Client                                          etcd                    Transfer Engine
   │                                                │                        │
   │  openSegment(segment_name)                        │                        │
   │───────────────────────────────────────────────>│                        │
   │                                                │                        │
   │  getSegmentDesc(segment_name)                  │                        │
   │  (从缓存或 etcd 获取)                              │                        │
   │<─────────────────────────────────────────────────│                        │
   │                                                │                        │
   │  返回 SegmentDesc:                                     │                        │
   │    - protocol: "rdma"                           │                        │
   │    - endpoint: "192.168.1.100:12345"                  │                        │
   │    - buffers: [{addr, rkey, lid, ...}]            │                        │
   │                                                │                        │
   │  构造 TransferRequest                              │                        │
   │    - opcode: WRITE                                 │                        │
   │    - source: local_ptr                          │                        │
   │    - target_id: segment_handle                 │                        │
   │    - target_offset: remote_addr + offset       │                        │
   │    - length: size                             │                        │
   │                                                │                        │
   │  submitTransfer()                                  │                        │
   │───────────────────────────────────────────────────────────────>│
   │                                                │                        │
   │  RDMA/NVMe-oF/TCP 传输数据                         │                        │
   │  (直接 DMA 传输，无需 CPU)                     │                        │
   │<─────────────────────────────────────────────────────────────────│
   │                                                │                        │
   │  getTransferStatus() wait COMPLETED               │                        │
   │  (轮询直到完成)                              │                        │
   │───────────────────────────────────────────────────────────────>│
```

---

## 8. 完整时序图

```
Python              store_py.cpp         real_client.cpp    client_service.cpp    master_service.cpp   etcd          TE
 │                    │                   │                │                │              │             │
 │ put_tensor(key, tensor)                    │                │                │              │             │
 │──────────────────>│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │ extract_tensor_info()                │                │                │              │             │
 │<─────────────────>│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │ put_parts(key, values, config)     │                │                │              │             │
 │──────────────────>│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │ put_parts_internal()              │                │                │              │             │
 │─────────────────>│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │ allocate(buffer)    │                │                │                │              │             │
 │<───────────────────│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │ memcpy(metadata + data)           │                │                │              │             │
 │<───────────────────────────────────│                │                │              │             │
 │                    │                    │                │                │              │             │
 │ Put(key, slices, config)           │                │                │              │             │
 │───────────────────────────────────>│                │                │              │             │
 │                    │                    │                │                │              │             │
 │                    │ PutStart(key, sizes, config)    │                │              │             │
 │                    │─────────────────────────────────>│                │              │             │
 │                    │                    │                │                │              │             │
 │                    │                    │ 查找/分配 segment           │              │             │
 │                    │                    │<────────────────────────────────────────────>│
 │                    │                    │                │                │              │             │
 │                    │                    │                │ 更新元数据    │              │             │
 │                    │                    │<─────────────────────────────────────────────│              │
 │                    │                    │                │                │              │             │
 │                    │                    │                │ 返回 replica_list          │             │
 │                    │                    │<──────────────────────────────────────────────│              │
 │                    │                    │                │                │              │             │
 │                    │                    │                │                │  openSegment(segment_name) │             
 │                    │                    │                │────────────────────────────>│              │
 │                    │                    │                │                │              │             │
 │                    │                    │                │                │ 查询 segment_desc         │
 │                    │                    │                │<─────────────────────────────│              │
 │                    │                    │                │                │              │             │
 │                    │                    │  TransferWrite(replica, slices)              │
 │                    │                    │───────────────────────────────────────────────>│
 │                    │                    │                │                │              │             │
 │                    │                    │                │                │  RDMA/NVMe 传输           │
 │                    │                    │                │<─────────────────────────────────────│
 │                    │                    │                │                │              │             │
 │                    │                    │                │                │              │             │
 │                    │                    │  PutEnd(key)    │                │              │             │
 │                    │                    │─────────────────────────────────>│                │              │             │
 │                    │                    │                │                │              │             │
 │                    │                    │                │ 更新状态为 COMPLETE         │
 │                    │                    │                │<────────────────────────────────────│
 │                    │                    │                │                │              │             │
 │                    │                    │                │ 返回成功    │              │             │
 │                    │                    │<──────────────────────────────────────────────│              │             │
 │                    │                    │                │                │              │             │
 │ 返回 0              │                    │                │                │              │             │
 │<───────────────────│                    │                │                │              │             │
 │                    │                    │                │                │              │             │
```

---

## 9. 元数据变化汇总

### 9.1 Python 层 → C++ 层

| 信息 | 说明 |
|------|------|
| `tensor.data_ptr()` | 原始数据指针 |
| `tensor.shape` | 张量形状 |
| `tensor.dtype` | 数据类型 |

### 9.2 C++ Wrapper → Client 层

| 信息 | 说明 |
|------|------|
| `values[0]` | TensorMetadata |
| `values[1]` | 原始数据 |

### 9.3 Client → Master (PutStart 请求)

| 信息 | 说明 |
|------|------|
| `key` | 对象键名 |
| `slice_lengths` | 数据大小数组 |
| `config.replica_num` | 副本数 |
| `client_id` | 客户端 ID |

### 9.4 Master → Client (PutStart 响应)

| 信息 | 说明 |
|------|------|
| `replica_list` | 副本信息列表 |
| `replica.segment_id` | 段 ID |
| `replica.offset` | 偏移量 |
| `replica.address` | 节点地址 |
| `replica.status` | PROCESSING |

### 9.5 Master 元数据 (PutStart 后)

| 字段 | 值 |
|------|-----|
| `client_id` | 创建客户端 |
| `put_start_time` | 当前时间 |
| `size` | 数据大小 |
| `lease_timeout` | - |
| `replicas[].status` | PROCESSING |
| `processing_keys` | 包含 key |

### 9.6 Master 元数据 (PutEnd 后)

| 字段 | 值 |
|------|-----|
| `replicas[].status` | COMPLETE |
| `lease_timeout` | now + TTL |
| `processing_keys` | 不包含 key |

---

## 10. 关键代码位置

| 功能 | 文件 | 行号 |
|------|------|------|
| Python put_tensor 入口 | `mooncake-integration/store/store_py.cpp` | 550 |
| 提取 tensor 信息 | `mooncake-integration/store/store_py.cpp` | 65 |
| 构造数据片段 | `mooncake-integration/store/store_py.cpp` | 534 |
| put_parts_internal | `mooncake-store/src/real_client.cpp` | 704 |
| 分配 buffer | `mooncake-store/src/real_client.cpp` | 733 |
| Client::Put | `mooncake-store/src/client_service.cpp` | 1021 |
| PutStart RPC | `mooncake-store/src/master_client.cpp` | 439 |
| Master PutStart | `mooncake-store/src/master_service.cpp` | 1100+ |
| Master PutEnd | `mooncake-store/src/master_service.cpp` | 1300+ |
| TransferWrite | `mooncake-store/src/client_service.cpp` | 2135 |
| TransferSubmitter | `mooncake-store/src/transfer_task.cpp` | 438 |
| TE openSegment | `mooncake-transfer-engine/src/transfer_engine_impl.cpp` | 401 |

---

## 附录：错误码处理

| 错误码 | 含义 | 处理 |
|--------|------|------|
| OBJECT_ALREADY_EXISTS | Key 已存在 | 返回成功，不覆盖 |
| NO_AVAILABLE_HANDLE | 空间不足 | 驱逐后重试或报错 |
| RPC_FAIL | 网络错误 | 重试 |
| OBJECT_NOT_FOUND | 对象不存在 | (PutEnd 时可能) |
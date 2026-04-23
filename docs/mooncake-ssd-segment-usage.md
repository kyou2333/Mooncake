# Mooncake SSD Segment 使用流程详解

## 目录
1. [概述](#概述)
2. [SSD Segment 初始化流程](#1-ssd-segment-初始化流程)
3. [MountSegment 与 MountLocalDiskSegment 的区别与联系](#2-mountsegment-与-mountlocaldisksegment-的区别与联系)
4. [信息注册流程](#3-信息注册流程)
5. [读写操作流程](#4-读写操作流程)
6. [DRAM 与 SSD 之间的换入换出流程](#5-dram-与-ssd-之间的换入换出流程)
7. [关键数据结构](#6-关键数据结构)
8. [配置参数](#7-配置参数)

---

## 概述

Mooncake 支持将 SSD 作为存储后端（Segment），实现内存数据的持久化存储。通过 `LocalDiskSegment` 管理 SSD 存储，支持三种存储后端类型：
- **FilePerKey**: 每个对象存储为独立文件
- **Bucket**: 多个对象分组存储到桶文件中
- **OffsetAllocator**: 基于偏移量分配的单文件存储

---

## 1. SSD Segment 初始化流程

### 1.1 配置加载

首先通过环境变量或代码配置 `FileStorageConfig`：

```cpp
// mooncake-store/src/file_storage.cpp:15-64
FileStorageConfig config = FileStorageConfig::FromEnvironment();
```

关键环境变量：
- `MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR`: 存储后端类型（bucket_storage_backend/file_per_key_storage_backend/offset_allocator_storage_backend）
- `MOONCAKE_OFFLOAD_FILE_STORAGE_PATH`: SSD 存储路径（必须是绝对路径）
- `MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES`: 本地客户端缓冲区大小
- `MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES`: 总存储大小限制
- `MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS`: 心跳间隔

### 1.2 创建 FileStorage 实例

```cpp
// mooncake-store/src/file_storage.cpp:146-203
FileStorage::FileStorage(const FileStorageConfig& config,
                         std::shared_ptr<Client> client,
                         const std::string& local_rpc_addr)
    : config_(config),
      client_(client),
      local_rpc_addr_(local_rpc_addr),
      client_buffer_allocator_(
          AlignedClientBufferAllocator::create(config.local_buffer_size, "")) {
    
    // 创建存储后端
    auto create_storage_backend_result = CreateStorageBackend(config_);
    storage_backend_ = create_storage_backend_result.value();
}
```

### 1.3 初始化存储后端

调用 `FileStorage::Init()` 完成完整初始化：

```cpp
// mooncake-store/src/file_storage.cpp:217-285
tl::expected<void, ErrorCode> FileStorage::Init() {
    // 1. 注册本地内存
    RegisterLocalMemory();
    
    // 2. 初始化存储后端（扫描现有文件、建立元数据）
    storage_backend_->Init();
    
    // 3. 查询是否启用 offloading
    auto enable_offloading = IsEnableOffloading();
    
    // 4. 挂载 LocalDiskSegment（向 Master 注册）
    client_->MountLocalDiskSegment(enable_offloading_);
    
    // 5. 扫描已有元数据并通知 Master
    storage_backend_->ScanMeta([this](const std::vector<std::string>& keys,
                                   std::vector<StorageObjectMetadata>& metadatas) {
        for (auto& metadata : metadatas) {
            metadata.transport_endpoint = local_rpc_addr_;
        }
        client_->NotifyOffloadSuccess(keys, metadatas);
        return ErrorCode::OK;
    });
    
    // 6. 启动心跳线程和 GC 线程
    heartbeat_thread_ = std::thread([this]() {
        while (heartbeat_running_.load()) {
            Heartbeat();
            std::this_thread::sleep_for(
                std::chrono::seconds(config_.heartbeat_interval_seconds));
        }
    });
    
    client_buffer_gc_thread_ = std::thread(&FileStorage::ClientBufferGCThreadFunc, this);
    return {};
}
```

### 1.4 MountLocalDiskSegment 服务端处理

```cpp
// mooncake-store/src/master_service.cpp:1593-1612
auto MasterService::MountLocalDiskSegment(const UUID& client_id,
                                         bool enable_offloading)
    -> tl::expected<void, ErrorCode> {
    if (!enable_offload_) {
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    }
    
    ScopedSegmentAccess segment_access = segment_manager_.getSegmentAccess();
    auto err = segment_access.MountLocalDiskSegment(client_id, enable_offloading);
    
    return {};
}
```

### 1.5 实际挂载操作

```cpp
// mooncake-store/src/segment.cpp:114-127
ErrorCode ScopedSegmentAccess::MountLocalDiskSegment(const UUID& client_id,
                                                    bool enable_offloading) {
    auto exist_segment_it =
        segment_manager_->client_local_disk_segment_.find(client_id);
    if (exist_segment_it !=
        segment_manager_->client_local_disk_segment_.end()) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    
    // 创建 LocalDiskSegment 并关联到 client_id
    segment_manager_->client_local_disk_segment_.emplace(
        client_id, std::make_shared<LocalDiskSegment>(enable_offloading));
    return ErrorCode::OK;
}
```

---

## 2. MountSegment 与 MountLocalDiskSegment 的区别与联系

### 2.1 两种挂载的本质区别

Mooncake 中有两种完全不同的 "Segment" 挂载机制：

| 对比项 | MountSegment | MountLocalDiskSegment |
|-------|--------------|----------------------|
| **目的** | 挂载 DRAM 内存段（用于数据存储） | 注册 SSD 换出能力（用于数据换出） |
| **存储位置** | 内存（DRAM/CXL） | 不涉及实际存储，只是注册换出资格 |
| **数据结构** | `MountedSegment`（包含 `Segment` + `BufferAllocator`） | `LocalDiskSegment`（包含 offloading 队列） |
| **是否需要分配内存** | 是，需要分配 buffer 和创建 allocator | 否，只是一个管理对象 |
| **注册到** | `mounted_segments_` + `client_segments_` + `allocator_manager_` | `client_local_disk_segment_` |
| **是否 RPC 调用** | 是，Client 调用 Master 的 `MountSegment` RPC | 是，Client 调用 Master 的 `MountLocalDiskSegment` RPC |

### 2.2 MountSegment（挂载内存段）

```cpp
// mooncake-store/src/segment.cpp:8-112
ErrorCode ScopedSegmentAccess::MountSegment(const Segment& segment,
                                            const UUID& client_id) {
    // 1. 检查参数有效性（buffer 地址、大小、对齐）
    // 2. 创建 BufferAllocator（Cachelib 或 Offset 类型）
    // 3. 注册到 SegmentManager：
    segment_manager_->allocator_manager_.addAllocator(segment.name, allocator);
    segment_manager_->client_segments_[client_id].push_back(segment.id);
    segment_manager_->mounted_segments_[segment.id] = {
        segment, SegmentStatus::OK, std::move(allocator)};
    segment_manager_->client_by_name_[segment.name] = client_id;
    // 4. 更新指标
    MasterMetricManager::instance().inc_total_mem_capacity(segment.name, size);
    return ErrorCode::OK;
}
```

**关键点**：
- 这是挂载实际可分配内存的段，用于对象的读写操作
- 每个 Segment 有对应的 `BufferAllocator`，用于内存分配
- Client 通过 `client_->MountSegment(segment)` RPC 调用 Master

### 2.3 MountLocalDiskSegment（注册 SSD 换出能力）

```cpp
// mooncake-store/src/segment.cpp:114-127
ErrorCode ScopedSegmentAccess::MountLocalDiskSegment(const UUID& client_id,
                                                     bool enable_offloading) {
    // 检查是否已存在
    auto exist_segment_it =
        segment_manager_->client_local_disk_segment_.find(client_id);
    if (exist_segment_it != segment_manager_->client_local_disk_segment_.end()) {
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    // 创建 LocalDiskSegment 对象（不分配实际存储）
    segment_manager_->client_local_disk_segment_.emplace(
        client_id, std::make_shared<LocalDiskSegment>(enable_offloading));
    return ErrorCode::OK;
}
```

**关键点**：
- **这是向 Master 注册该 Client 具备 SSD 换出能力**，不是挂载实际的 SSD 存储
- 实际的 SSD 存储后端由 `FileStorage` + `StorageBackend` 在 Client 端管理
- 注册后，Master 可以将该 Client 的内存段中的对象推入换出队列
- Client 通过 `client_->MountLocalDiskSegment(enable_offloading)` RPC 调用 Master

### 2.4 联系与协同工作流程

```
┌─────────────────────────────────────────────────────────────────┐
│                        Master (MasterService)                   │
│                                                                 │
│  mounted_segments_          client_local_disk_segment_          │
│  (DRAM 段)                  (SSD 换出注册)                    │
│  ├─ Segment A ── Client 1  ├─ Client 1 ── LocalDiskSegment │
│  ├─ Segment B ── Client 2  ├─ Client 2 ── LocalDiskSegment │
│  └─ Segment C ── Client 3  └─ (Client 3 未注册 SSD 换出)    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                              ▲
                               │ RPC 调用
                               │
┌─────────────────────────────────────────────────────────────────┐
│                  Client 1 (本地)                               │
│                                                                 │
│  FileStorage ─── StorageBackend (SSD 实际存储)                 │
│      │                                                        │
│      └── BucketStorageBackend / OffsetAllocatorStorageBackend   │
│           (数据实际写入 SSD 文件)                               │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**协同流程**：
1. Client 调用 `MountSegment` 挂载 DRAM 段 → 可存储对象数据
2. Client 调用 `MountLocalDiskSegment` 注册 SSD 换出能力 → Master 知道该 Client 可以换出数据到 SSD
3. 当内存不足时，Master 的 `EvictionThread` 选择 Client 1 的 DRAM 段中的对象
4. Master 将对象推入 `client_local_disk_segment_[client_id]->offloading_objects`
5. Client 1 通过 `OffloadObjectHeartbeat` 心跳获取待换出对象列表
6. Client 1 从 DRAM 读取数据，通过 `StorageBackend` 写入本地 SSD
7. Client 1 通知 Master 换出成功，Master 将副本类型从 `MEMORY` 改为 `DISK`

### 2.5 回答：挂载 SSD Segment 需要向 Master 注册吗？

**需要**。但需要注意：

1. **`MountLocalDiskSegment` 本身就是向 Master 注册的 RPC 调用**
   ```cpp
   // mooncake-store/src/client_service.cpp:1811-1821
   tl::expected<void, ErrorCode> Client::MountLocalDiskSegment(
       bool enable_offloading) {
       // 调用 Master 的 MountLocalDiskSegment RPC
       auto response =
           master_client_.MountLocalDiskSegment(client_id_, enable_offloading);
       return response;
   }
   ```

2. **这个"注册"不是挂载实际的 SSD 存储**，而是告诉 Master："我（这个 Client）具备 SSD 换出能力，你可以把我的 DRAM 数据换出到 SSD"

3. **实际的 SSD 存储是在 Client 本地初始化的**：
   ```cpp
   // 在 FileStorage::Init() 中
   storage_backend_ = CreateStorageBackend(config_);  // 创建本地 SSD 后端
   storage_backend_->Init();  // 初始化本地 SSD 存储
   client_->MountLocalDiskSegment(enable_offloading_);  // 向 Master 注册换出能力
   ```

---

### 2.6 SSD 容量管理：Master 不管理 SSD 空间

**重要结论：Master 不对 SSD 进行容量管理，也不使用位图（bitmap）管理 SSD Segment。**

#### Master 对 SSD 的认知

Master 对 SSD 的认知非常有限，仅通过 `MasterMetricManager` 记录**全局 SSD 容量指标**（非 per-segment）：

```cpp
// mooncake-store/src/master_metric_manager.cpp:547-552
void MasterMetricManager::inc_total_file_capacity(int64_t val) {
    file_total_capacity_.inc(val);  // 全局 SSD 容量（指标，非管理）
}

void MasterMetricManager::dec_total_file_capacity(int64_t val) {
    file_total_capacity_.dec(val);
}
```

这个 `file_total_capacity_` **只是一个 Prometheus 指标**，用于监控，不用于实际的容量分配或地址管理。

#### SSD 空间管理的实际位置：Client 本地 StorageBackend

SSD 的空间管理完全由 **Client 本地的 StorageBackend** 负责，Master 不参与：

| 管理维度 | Master | Client (StorageBackend) |
|-----------|--------|----------------------|
| **容量管理** | 仅记录全局指标（`file_total_capacity_`） | 实际管理空间分配 |
| **位图/分配器** | ❌ 不使用 | ✅ 使用（取决于后端类型） |
| **Key 寻址** | 通过 `DiskReplicaData.file_path` 记录路径 | ✅ 直接管理文件/偏移量 |
| **空间释放** | ❌ 不参与 | ✅ 通过 EraseReplicas 触发 eviction |

#### 三种后端的空间管理方式

##### 1. FilePerKey 后端

```cpp
// mooncake-store/src/storage_backend.cpp:462-466
// 使用 FIFO 队列管理文件，不支持位图
std::list<FileRecord> file_write_queue_;  // FIFO 队列
std::unordered_map<std::string, std::list<FileRecord>::iterator> file_queue_map_;

// 空间管理：检查可用空间，不足时按 FIFO 驱逐
bool StorageBackend::CheckDiskSpace(size_t required_size);
FileRecord StorageBackend::EvictFile();  // FIFO 驱逐
```

- **无位图**，使用 FIFO 队列管理文件
- Key 寻址：文件路径即 key 的编码，`file_path` 直接对应 key
- 空间管理：记录已用空间 `used_space_`，达到限额时按 FIFO 驱逐最早写入的文件

##### 2. Bucket 后端

```cpp
// mooncake-store/include/storage_backend.h:925-930
// 使用有序 map 管理桶
std::map<int64_t, std::shared_ptr<BucketMetadata>> GUARDED_BY(mutex_) buckets_;

// 每个桶有自己的大小和 key 列表
struct BucketMetadata {
    int64_t meta_size;
    int64_t data_size;
    std::vector<std::string> keys;
    std::vector<BucketObjectMetadata> metadatas;
};
```

- **无位图**，使用 `std::map<int64_t, BucketMetadata>` 管理桶
- Key 寻址：通过 `object_bucket_map_` 查找 key 所在的桶 ID，再在桶内查找偏移量
  ```cpp
  // mooncake-store/include/storage_backend.h:926-927
  std::unordered_map<std::string, StorageObjectMetadata> GUARDED_BY(mutex_)
      object_bucket_map_;  // key -> 桶内元数据
  ```
- 空间管理：跟踪 `total_size_`，桶大小超限时创建新桶

##### 3. OffsetAllocator 后端

```cpp
// mooncake-store/include/storage_backend.h:1145-1152
// 使用真正的分配器管理偏移量
std::shared_ptr<offset_allocator::OffsetAllocator> allocator_;
std::string data_file_path_;  // 单个数据文件

// 分片元数据（无位图，使用哈希表）
std::array<MetadataShard, kNumShards> shards_;
// 每个 shard 内有：
struct ObjectEntry {
    uint64_t offset;        // 在 data_file 中的偏移量
    uint32_t total_size;     // 总大小（header + key + value）
    uint32_t value_size;     // value 大小
    AllocationPtr allocation;   // 引用计数的分配句柄
};
```

- **无位图**，使用 `OffsetAllocator` 管理文件内的偏移量分配
- Key 寻址：通过 `shards_[hash(key) % kNumShards].map` 查找 key 对应的 `ObjectEntry`，获取 `offset`
- 空间管理：`OffsetAllocator` 内部管理空闲空间，类似内存分配器但用于文件偏移量

#### Key 寻址总结

```
Master 记录的元数据（用于告知 Client 数据位置）：
┌─────────────────────────────────────────────┐
│  ObjectMetadata.replicas_[]                │
│  └─ Replica {                                │
│       type: DISK                              │
│       data: DiskReplicaData {                  │
│           file_path: "/data/bucket_12345.meta" │  ← SSD 上的路径
│           object_size: 1073741824                │
│       }                                      │
│  }                                          │
└─────────────────────────────────────────────┘
         │
         │ Client 根据 file_path 寻址：
         ▼
┌─────────────────────────────────────────────┐
│  StorageBackend 根据后端类型寻址：          │
│                                              │
│  FilePerKey: file_path 即文件路径          │
│    → 直接 open(file_path) 读取              │
│                                              │
│  Bucket: file_path = bucket_12345.meta      │
│    → 根据 key 在桶内查找 offset               │
│    → pread(bucket_data_fd, offset, size)      │
│                                              │
│  OffsetAllocator: file_path = kv_cache.data  │
│    → 根据 key 查找 ObjectEntry.offset         │
│    → pread(data_fd, offset, total_size)       │
└─────────────────────────────────────────────┘
```

#### 为什么 Master 不用位图管理 SSD？

1. **SSD 是 Client 本地存储**：每个 Client 有自己的 SSD 存储路径，Master 不知道也不关心
2. **去中心化设计**：空间管理在 Client 本地完成，避免 Master 成为瓶颈
3. **元数据简单**：Master 只需记录 `file_path`，真正的空间管理由专门的 StorageBackend 处理
4. **类似本地文件系统**：就像操作系统不关心进程内部的 malloc 位图一样，Master 不关心 Client 本地的 SSD 分配细节

---

---

## 3. 信息注册流程

### 3.1 注册的信息

当 SSD Segment 挂载时，注册的信息包括：

| 信息项 | 数据结构 | 说明 |
|-------|---------|------|
| Client ID | `UUID` | 客户端唯一标识 |
| Enable Offloading | `bool` | 是否启用换出功能 |
| Offloading Objects | `std::unordered_map<std::string, int64_t>` | 待换出的对象（key -> size） |

### 3.2 LocalDiskSegment 结构

```cpp
// mooncake-store/include/segment.h:46-59
struct LocalDiskSegment {
    mutable Mutex offloading_mutex_;          // 保护 offloading_objects 的互斥锁
    bool enable_offloading;                   // 是否启用 offloading
    std::unordered_map<std::string, int64_t>  // 待换出对象映射
        GUARDED_BY(offloading_mutex_) offloading_objects;
    
    explicit LocalDiskSegment(bool enable_offloading)
        : enable_offloading(enable_offloading) {}
};
```

### 3.3 Segment Manager 中的存储

```cpp
// mooncake-store/include/segment.h:300-302
std::unordered_map<UUID, std::shared_ptr<LocalDiskSegment>,
                   boost::hash<UUID>>
    client_local_disk_segment_;  // client_id -> local_disk_segment
```

### 3.4 心跳注册 Offloading 信息

客户端定期发送心跳，获取需要换出的对象列表：

```cpp
// mooncake-store/src/master_service.cpp:1614-1634
auto MasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                          bool enable_offloading)
    -> tl::expected<std::unordered_map<std::string, int64_t>, ErrorCode> {
    
    ScopedLocalDiskSegmentAccess local_disk_segment_access =
        segment_manager_.getLocalDiskSegmentAccess();
    auto& client_local_disk_segment =
        local_disk_segment_access.getClientLocalDiskSegment();
    
    auto local_disk_segment_it = client_local_disk_segment.find(client_id);
    
    MutexLocker locker(&local_disk_segment_it->second->offloading_mutex_);
    local_disk_segment_it->second->enable_offloading = enable_offloading;
    
    if (enable_offloading) {
        // 返回当前待换出的对象列表
        return std::move(local_disk_segment_it->second->offloading_objects);
    }
    return {};
}
```

---

## 4. 读写操作流程

### 4.1 写入（Offload）流程

数据从 DRAM 换出到 SSD 的写入操作：

```cpp
// mooncake-store/src/file_storage.cpp:324-396
tl::expected<void, ErrorCode> FileStorage::OffloadObjects(
    const std::unordered_map<std::string, int64_t>& offloading_objects) {
    
    // 1. 如果是 Bucket 后端，先分配桶
    std::vector<std::vector<std::string>> buckets_keys;
    if (auto bucket_backend =
            std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_)) {
        bucket_backend->AllocateOffloadingBuckets(offloading_objects, buckets_keys);
    }
    
    // 2. 定义完成回调：通知 Master 添加 DISK 副本
    auto complete_handler =
        [this](const std::vector<std::string>& keys,
               std::vector<StorageObjectMetadata>& metadatas) -> ErrorCode {
            for (auto& metadata : metadatas) {
                metadata.transport_endpoint = local_rpc_addr_;
            }
            return client_->NotifyOffloadSuccess(keys, metadatas);
        };
    
    // 3. 定义驱逐回调：通知 Master 驱逐被覆盖的 DISK 副本
    auto eviction_handler = [this](const std::string& evicted_key) {
        client_->EvictDiskReplica(evicted_key, ReplicaType::LOCAL_DISK);
    };
    
    // 4. 对每个桶执行 BatchOffload
    for (const auto& keys : buckets_keys) {
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        
        // 查询 DRAM 中的切片数据
        BatchQuerySegmentSlices(keys, batch_object);
        
        // 执行换出
        storage_backend_->BatchOffload(
            batch_object, complete_handler, eviction_handler);
    }
    return {};
}
```

### 4.2 读取（Load）流程

从 SSD 读取数据到 DRAM：

```cpp
// mooncake-store/src/file_storage.cpp:287-322
tl::expected<std::vector<uint64_t>, ErrorCode> FileStorage::BatchGet(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    
    // 1. 分配本地缓冲区（考虑 O_DIRECT 对齐）
    auto allocated_batch = AllocateBatch(keys, sizes);
    
    // 2. 从 SSD 加载数据到缓冲区
    auto result = BatchLoad(allocated_batch->slices);
    
    // 3. 更新指针并返回
    for (size_t i = 0; i < keys.size(); ++i) {
        auto it = allocated_batch->slices.find(keys[i]);
        if (it != allocated_batch->slices.end()) {
            allocated_batch->pointers[i] =
                reinterpret_cast<uintptr_t>(it->second.ptr);
        }
    }
    return allocated_batch->pointers;
}
```

### 4.3 BatchLoad 实现

```cpp
// mooncake-store/src/file_storage.cpp:444-458
tl::expected<void, ErrorCode> FileStorage::BatchLoad(
    std::unordered_map<std::string, Slice>& batch_object) {
    
    // 调用存储后端的 BatchLoad
    auto result = storage_backend_->BatchLoad(batch_object);
    return result;
}
```

### 4.4 存储后端接口

```cpp
// mooncake-store/include/storage_backend.h:224-260
class StorageBackendInterface {
public:
    // 初始化存储后端
    virtual tl::expected<void, ErrorCode> Init() = 0;
    
    // 批量换出（DRAM -> SSD）
    virtual tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch_object,
        std::function<ErrorCode(const std::vector<std::string>& keys,
                                std::vector<StorageObjectMetadata>& metadatas)>
            complete_handler,
        std::function<void(const std::string& evicted_key)> eviction_handler =
            nullptr) = 0;
    
    // 批量加载（SSD -> DRAM）
    virtual tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batched_slices) = 0;
    
    // 检查对象是否存在
    virtual tl::expected<bool, ErrorCode> IsExist(const std::string& key) = 0;
};
```

---

## 5. DRAM 与 SSD 之间的换入换出流程

### 5.1 换出（DRAM -> SSD）完整流程

#### 谁控制换出？

换出是 **Master 主导、Client 执行** 的协同过程：

| 控制方 | 角色 | 具体职责 |
|-------|------|----------|
| **Master（主导）** | 决策层 | 1. 监控全局内存使用率（`EvictionThreadFunc`） |
| | | 2. 选择待驱逐的对象（`BatchEvict`） |
| | | 3. 将对象推入对应 Client 的换出队列（`PushOffloadingQueue`） |
| | | 4. 通过心跳返回换出列表给 Client |
| **Client（执行）** | 执行层 | 1. 定期发送心跳获取待换出对象列表 |
| | | 2. 从 DRAM 读取数据（`BatchQuerySegmentSlices`） |
| | | 3. 将数据写入本地 SSD（`StorageBackend::BatchOffload`） |
| | | 4. 通知 Master 换出成功（`NotifyOffloadSuccess`），更新副本元数据 |

**关键理解**：
- Master **不会直接写 SSD**，它只负责决策"哪些对象该换出"
- Client **不自主决定换出**，它只是按 Master 的指示执行换出操作
- 这个设计是因为 Master 掌握全局内存状态，能做出最优的换出决策

#### 触发条件
当内存使用率超过高水位线时，触发换出：

```cpp
// mooncake-store/src/master_service.cpp:1697-1737
void MasterService::EvictionThreadFunc() {
    while (eviction_running_) {
        double used_ratio =
            MasterMetricManager::instance().get_global_mem_used_ratio();
        
        // 触发条件：内存使用率 > 高水位线
        if (used_ratio > eviction_high_watermark_ratio_) {
            double evict_ratio_target = std::max(
                eviction_ratio_,
                used_ratio - eviction_high_watermark_ratio_ + eviction_ratio_);
            
            // 执行批量驱逐
            BatchEvict(evict_ratio_target, evict_ratio_lowerbound);
        }
        std::this_thread::sleep_for(
            std::chrono::milliseconds(kEvictionThreadSleepMs));
    }
}
```

#### 选择驱逐对象

```cpp
// mooncake-store/src/master_service.cpp:2767-2884
void MasterService::BatchEvict(double evict_ratio_target,
                               double evict_ratio_lowerbound) {
    
    // 可驱逐副本的条件：
    // 1. 是内存副本 (is_memory_replica)
    // 2. 已完成 (is_completed)
    // 3. 引用计数为 0 (get_refcnt() == 0)
    auto can_evict_replicas = [](const ObjectMetadata& metadata) {
        return metadata.HasReplica([](const Replica& replica) {
            return replica.is_memory_replica() && replica.is_completed() &&
                   replica.get_refcnt() == 0;
        });
    };
    
    // 两阶段驱逐：
    // 第一阶段：驱逐没有 soft pin 的对象
    // 第二阶段：如果需要，驱逐有 soft pin 的对象
    
    for (size_t i = 0; i < kNumShards; i++) {
        // 遍历元数据，选择可驱逐的对象
        for (auto it = shard->metadata.begin(); it != shard->metadata.end(); ++it) {
            if (it->second.IsLeaseExpired(now) &&
                can_evict_replicas(it->second)) {
                
                if (!it->second.IsSoftPinned(now)) {
                    // 第一阶段候选
                    candidates.push_back(it->second.lease_timeout);
                } else if (allow_evict_soft_pinned_objects_) {
                    // 第二阶段候选
                    soft_pin_objects.push_back(it->second.lease_timeout);
                }
            }
        }
        
        // 执行驱逐：删除内存副本
        evict_replicas = [](ObjectMetadata& metadata) {
            return metadata.EraseReplicas([](const Replica& replica) {
                return replica.is_memory_replica() && replica.is_completed() &&
                       replica.get_refcnt() == 0;
            });
        };
    }
}
```

#### 推入换出队列

驱逐内存副本后，将对象推入换出队列：

```cpp
// mooncake-store/src/master_service.cpp:1655-1695
tl::expected<void, ErrorCode> MasterService::PushOffloadingQueue(
    const std::string& key, const Replica& replica) {
    
    // 获取对象所在的 segment
    const auto& segment_names = replica.get_segment_names();
    
    for (const auto& segment_name_it : segment_names) {
        // 查找对应的 LocalDiskSegment
        ScopedLocalDiskSegmentAccess local_disk_segment_access =
            segment_manager_.getLocalDiskSegmentAccess();
        
        auto& client_local_disk_segment =
            local_disk_segment_access.getClientLocalDiskSegment();
        auto local_disk_segment_it =
            client_local_disk_segment.find(client_id_it->second);
        
        // 添加到 offloading_objects
        MutexLocker locker(&local_disk_segment_it->second->offloading_mutex_);
        local_disk_segment_it->second->offloading_objects.emplace(
            key, replica.get_descriptor().get_memory_descriptor().buffer_descriptor.size_);
    }
    return {};
}
```

#### 客户端执行换出

客户端通过心跳获取换出列表，然后执行换出：

```cpp
// mooncake-store/src/file_storage.cpp:411-442
tl::expected<void, ErrorCode> FileStorage::Heartbeat() {
    std::unordered_map<std::string, int64_t> offloading_objects;
    
    // Step 1: 发送心跳，获取待换出对象
    {
        MutexLocker locker(&offloading_mutex_);
        auto heartbeat_result = client_->OffloadObjectHeartbeat(
            enable_offloading_, offloading_objects);
    }
    
    // Step 2: 执行换出（将数据写入 SSD）
    auto offload_result = OffloadObjects(offloading_objects);
    
    return {};
}
```

#### 实际写入 SSD

```cpp
// mooncake-store/src/client_service.cpp:2056-2113
void Client::PutToLocalFile(const std::string& key,
                            const std::vector<Slice>& slices,
                            const DiskDescriptor& disk_descriptor) {
    
    // 将数据拼接成连续字符串
    std::string value;
    for (const auto& slice : slices) {
        value.append(static_cast<char*>(slice.ptr), slice.size);
    }
    
    // 异步写入 SSD
    write_thread_pool_.enqueue([this, backend = storage_backend_, key,
                                value = std::move(value), path] {
        // 存储对象
        auto store_result = backend->StoreObject(path, value, key);
        
        if (store_result) {
            // 通知 Master 更新副本信息
            master_client_.PutEnd(key, replica_type);
        } else {
            // 失败则撤销
            master_client_.PutRevoke(key, replica_type);
        }
    });
}
```

#### 换出时 Master 对 Key 元数据的修改（附例子）

换出过程中，Master 对对象的元数据（`ObjectMetadata`）进行以下修改：

##### 换出前的元数据状态

假设有一个对象 `key="tensor_123"`，换出前：

```
ObjectMetadata {
    client_id: Client1
    size: 1073741824  (1GB)
    replicas_: [
        Replica 1: {
            type: MEMORY
            status: COMPLETE
            refcnt: 0
            data: MemoryReplicaData { buffer: 0x7f8a40000000, size: 1GB }
        }
    ]
}
```

##### 步骤1：BatchEvict 删除内存副本

```cpp
// mooncake-store/src/master_service.cpp:2792-2797
auto evict_replicas = [](ObjectMetadata& metadata) {
    return metadata.EraseReplicas([](const Replica& replica) {
        return replica.is_memory_replica() && replica.is_completed() &&
               replica.get_refcnt() == 0;
    });
};
```

**执行后**：`replicas_` 中的 MEMORY 副本被删除

```
ObjectMetadata {
    client_id: Client1
    size: 1073741824
    replicas_: [ ]  // 空！没有副本了
}
```

如果 `IsValid()` 返回 false（没有副本了），对象会被删除：
```cpp
// mooncake-store/src/master_service.cpp:2870-2874
if (it->second.IsValid() == false) {
    it = shard->metadata.erase(it);  // 从元数据中删除对象
}
```

##### 步骤2：PushOffloadingQueue 加入换出队列

```cpp
// mooncake-store/src/master_service.cpp:1655-1695
// 将对象 key 和大小加入 Client1 的 offloading_objects
local_disk_segment_it->second->offloading_objects.emplace(
    key, replica.get_descriptor().get_memory_descriptor().buffer_descriptor.size_);
```

**此时**：
- 对象元数据可能已被删除（如果没有其他副本）
- 换出队列：`client_local_disk_segment_[Client1]->offloading_objects = {"tensor_123": 1073741824}`

##### 步骤3：Client 写入 SSD 后通知 Master

```cpp
// mooncake-store/src/master_service.cpp:1636-1653
auto MasterService::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    for (size_t i = 0; i < keys.size(); ++i) {
        // 创建一个新的 DISK 副本
        Replica replica(client_id, metadatas[i].data_size,
                        metadatas[i].transport_endpoint, ReplicaStatus::COMPLETE);
        // 添加到元数据（如果对象已被删除，会重新创建）
        auto res = AddReplica(client_id, keys[i], replica);
    }
}
```

**执行后**：元数据重新创建或更新，现在有 DISK 副本

```
ObjectMetadata {
    client_id: Client1
    size: 1073741824
    replicas_: [
        Replica 1: {
            type: DISK  // 注意：现在是 DISK，不是 MEMORY 了！
            status: COMPLETE
            data: DiskReplicaData { 
                file_path: "/data/file_storage/bucket_12345.meta",
                object_size: 1073741824 
            }
        }
    ]
}
```

##### 完整换出流程图

```
换出前:
┌──────────────────────────────────────────────┐
│  Object: "tensor_123"                     │
│  replicas_: [MEMORY (1GB, status=COMPLETE)] │
└──────────────────────────────────────────────┘
                      │
                      ▼ BatchEvict()
┌──────────────────────────────────────────────┐
│  Object: "tensor_123"                     │
│  replicas_: [ ]  ← MEMORY 被删除           │
│  如果只有这一个副本 → 对象被删除               │
└──────────────────────────────────────────────┘
                      │
                      ▼ PushOffloadingQueue()
┌──────────────────────────────────────────────┐
│  Client1's offloading_objects:               │
│  {"tensor_123": 1073741824}               │
└──────────────────────────────────────────────┘
                      │
                      ▼ Client 写入 SSD
                      │ (BatchOffload)
                      │
                      ▼ NotifyOffloadSuccess()
┌──────────────────────────────────────────────┐
│  Object: "tensor_123" (可能重新创建)        │
│  replicas_: [DISK (1GB, status=COMPLETE)]  │
│  ← 注意：MEMORY 没了，现在是 DISK！          │
└──────────────────────────────────────────────┘
```

**关键总结**：
1. MEMORY 副本被 `EraseReplicas()` **删除**
2. 如果对象没有其他副本，对象可能从元数据中 **删除**
3. 写入 SSD 成功后，通过 `AddReplica()` **添加新的 DISK 副本**
4. Master 元数据中的副本类型从 `MEMORY` 变为 `DISK`

---

### 5.2 换入（SSD -> DRAM）完整流程

#### 谁控制换入？

换入是 **Client 主动发起** 的：

| 控制方 | 角色 | 具体职责 |
|-------|------|----------|
| **Client（主动）** | 发起层 | 1. 应用请求数据时，Client 发现内存无副本 |
| | | 2. Client 调用 `FileStorage::BatchGet()` 从 SSD 读取 |
| | | 3. 分配本地缓冲区，调用 `BatchLoad()` 加载数据 |
| **Master（被动）** | 元数据层 | 1. 维护对象的 DISK 副本元数据 |
| | | 2. Client 查询时返回 DISK 副本的描述符（`DiskDescriptor`） |
| | | 3. 不直接参与数据读取过程 |

**关键理解**：
- 换入是 **按需加载（on-demand）**，不像换出由 Master 主动触发
- Client 通过 `BatchQuery` 查询副本位置，发现只有 DISK 副本时，自动触发 `BatchGet` 从 SSD 读取
- 数据直接由 Client 的 `StorageBackend` 从本地 SSD 读取，不经过 Master

#### 换入后的数据位置：临时缓冲区，不更新 Master 元数据

**重要**：换入时，数据被读取到 **Client 本地的临时缓冲区**（`client_buffer_allocated_batches_`），**不会**在 Master 中创建新的 MEMORY 副本。

```cpp
// mooncake-store/src/file_storage.cpp:287-322
tl::expected<std::vector<uint64_t>, ErrorCode> FileStorage::BatchGet(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    
    // 1. 分配本地缓冲区（有 TTL，到期后 GC 回收）
    auto allocated_batch = AllocateBatch(keys, sizes);
    
    // 2. 从 SSD 加载数据到缓冲区（临时读取，不创建新副本）
    auto result = BatchLoad(allocated_batch->slices);
    
    // 3. 将缓冲区指针返回给应用
    // 注意：此时 Master 元数据中该对象仍然只有 DISK 副本！
    return allocated_batch->pointers;
}
```

缓冲区管理：
```cpp
// mooncake-store/src/file_storage.cpp:313-314
MutexLocker locker(&client_buffer_mutex_);
client_buffer_allocated_batches_.emplace_back(std::move(allocated_batch));

// TTL 到期后自动 GC（默认 5 秒）
// mooncake-store/src/file_storage.cpp:578-599
void FileStorage::ClientBufferGCThreadFunc() {
    while (client_buffer_gc_running_) {
        {
            MutexLocker locker(&client_buffer_mutex_);
            auto now = std::chrono::steady_clock::now();
            client_buffer_allocated_batches_.erase(
                std::remove_if(
                    client_buffer_allocated_batches_.begin(),
                    client_buffer_allocated_batches_.end(),
                    [&](const std::shared_ptr<AllocatedBatch>& batch) {
                        return now >= batch->lease_timeout;  // TTL 到期
                    }),
                client_buffer_allocated_batches_.end());
        }
        std::this_thread::sleep_for(
            std::chrono::seconds(config_.client_buffer_gc_interval_seconds));
    }
}
```

**总结**：换入是 **临时的、本地的**，不会改变 Master 对数据位置的认知（仍然是 DISK 副本）。应用用完数据后，缓冲区被 GC 回收，下次访问需要再次从 SSD 读取。

#### 换入时 Master 元数据会变吗？

**不会**。换入（SSD → DRAM）只是从 SSD 读取数据到 Client 的**本地临时缓冲区**，不会改变 Master 中的元数据。

```
换入前 Master 元数据：
ObjectMetadata {
    replicas_: [
        Replica: { type: DISK, status: COMPLETE, ... }
    ]
}

换入操作：Client 调用 BatchGet() → BatchLoad() 从 SSD 读数据到本地缓冲区
        → 返回指针给应用

换入后 Master 元数据：
ObjectMetadata {
    replicas_: [
        Replica: { type: DISK, status: COMPLETE, ... }  // 没变！
    ]
}

注意：缓冲区有 TTL（默认 5 秒），到期后自动 GC 回收。
      下次访问需要再次从 SSD 读取。
```

**对比表：换出 vs 换入对 Master 元数据的影响**

| 操作 | Master 元数据变化 | 数据位置变化 |
|------|-----------------|---------------|
| **换出（DRAM → SSD）** | **有变化**：MEMORY 副本删除，添加 DISK 副本 | DRAM 释放，数据写入 SSD |
| **换入（SSD → DRAM）** | **无变化**：元数据仍认为数据在 DISK | 临时读到本地缓冲区（TTL 到期删除） |

### 5.3 换入换出控制流程图

```
┌─────────────────────────────────────────────────────────────────┐
│                        Master (决策层)                         │
│                                                                 │
│  EvictionThreadFunc() 监控内存使用率                             │
│         │                                                        │
│         ▼                                                        │
│  BatchEvict() 选择可驱逐对象 (refcnt==0, 无软固定)               │
│         │                                                        │
│         ▼                                                        │
│  PushOffloadingQueue() 推入对应 Client 的 offloading_objects     │
│         │                                                        │
│         ▼                                                        │
│  OffloadObjectHeartbeat() 返回待换出列表给 Client              │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                               │
                               │ RPC: 心跳返回换出列表
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Client (执行层)                                │
│                                                                 │
│  Heartbeat() 发送心跳，获取 offloading_objects                 │
│         │                                                        │
│         ▼                                                        │
│  OffloadObjects() 执行换出                                      │
│         │                                                        │
│         ├──> BatchQuerySegmentSlices() 从 DRAM 读取数据         │
│         │                                                        │
│         └──> StorageBackend::BatchOffload() 写入 SSD            │
│                          │                                       │
│                          ▼                                       │
│               NotifyOffloadSuccess() 通知 Master 更新副本元数据   │
│                                                                 │
│  ===== 换入流程（Client 主动发起）=====                        │
│                                                                 │
│  应用请求数据 → BatchGet()                                      │
│         │                                                        │
│         ▼                                                        │
│  BatchQuery() 查询副本位置 → 发现只有 DISK 副本                 │
│         │                                                        │
│         ▼                                                        │
│  AllocateBatch() 分配本地缓冲区                                 │
│         │                                                        │
│         ▼                                                        │
│  BatchLoad() 从 SSD 读取数据到缓冲区                            │
│         │                                                        │
│         ▼                                                        │
│  返回数据指针给应用                                              │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**控制总结**：
- **换出**：Master 控制决策，Client 执行写入
- **换入**：Client 主动发起，Master 不直接参与数据读取

---

## 6. 关键数据结构

### 6.1 Replica（副本）

```cpp
// mooncake-store/include/replica.h:145-411
class Replica {
    ReplicaID id_;                    // 副本唯一 ID
    std::variant<MemoryReplicaData,   // 内存副本数据
                 DiskReplicaData,     // 磁盘副本数据
                 LocalDiskReplicaData> data_;
    ReplicaStatus status_;            // 副本状态
    std::atomic<uint32_t> refcnt_;   // 引用计数
};

// 磁盘副本数据
struct DiskReplicaData {
    std::string file_path;    // SSD 上的文件路径
    uint64_t object_size = 0; // 对象大小
};

// 磁盘副本描述符
struct DiskDescriptor {
    std::string file_path{};    // 文件路径
    uint64_t object_size = 0;  // 对象大小
    YLT_REFL(DiskDescriptor, file_path, object_size);
};
```

### 6.2 StorageObjectMetadata

存储对象的元数据，用于跟踪 SSD 上的对象信息。

### 6.3 存储后端类型

```cpp
// mooncake-store/include/storage_backend.h:151
enum class StorageBackendType {
    kFilePerKey,        // 每个 key 一个文件
    kBucket,            // 桶式存储（多个对象存一个文件）
    kOffsetAllocator    // 偏移量分配器（单文件偏移量管理）
};
```

---

## 7. 配置参数

### 7.1 FileStorageConfig

```cpp
// mooncake-store/include/storage_backend.h:178-222
struct FileStorageConfig {
    StorageBackendType storage_backend_type = StorageBackendType::kBucket;
    std::string storage_filepath = "/data/file_storage";
    int64_t local_buffer_size = 1280 * kMB;  // ~1.2 GB
    int64_t scanmeta_iterator_keys_limit = 20000;
    int64_t total_keys_limit = 10'000'000;
    int64_t total_size_limit = 2ULL * 1024 * 1024 * 1024 * 1024; // 2 TB
    uint32_t heartbeat_interval_seconds = 10;
    uint32_t client_buffer_gc_interval_seconds = 1;
    uint64_t client_buffer_gc_ttl_ms = 5000;
    bool use_uring = false;  // 是否使用 io_uring
};
```

### 7.2 驱逐相关配置

| 参数 | 说明 | 默认值 |
|-----|------|-------|
| `eviction_high_watermark_ratio_` | 触发驱逐的内存使用率阈值 | 0.8 (80%) |
| `eviction_ratio_` | 每次驱逐的目标比例 | 0.1 (10%) |
| `allow_evict_soft_pinned_objects_` | 是否允许驱逐软固定对象 | false |
| `offloading_queue_limit_` | 换出队列大小限制 | 10000 |

---

## 总结

Mooncake 的 SSD Segment 使用流程可以概括为：

### 核心概念区分
- **MountSegment**：挂载 DRAM 内存段，用于数据存储，需要分配内存和创建 Allocator
- **MountLocalDiskSegment**：向 Master 注册 SSD 换出能力（不分配存储），表示"我可以换出数据到 SSD"

### 换入换出控制
- **换出（DRAM → SSD）**：**Master 主导决策，Client 执行写入**
  - Master 监控内存使用率，超过阈值时选择可驱逐对象
  - Master 将对象推入 Client 的换出队列
  - Client 通过心跳获取换出列表，执行实际数据写入 SSD
  - **元数据变化**：MEMORY 副本删除，添加新的 DISK 副本

- **换入（SSD → DRAM）**：**Client 主动发起**
  - 应用请求数据时，Client 发现内存无副本
  - Client 从 SSD 读取数据到本地缓冲区（临时，有 TTL）
  - Master 只提供副本元数据，不参与数据读取
  - **元数据无变化**：Master 仍认为数据在 DISK

### 完整流程
1. **初始化**：Client 通过 `FileStorage::Init()` 初始化本地 SSD 存储后端
2. **注册换出能力**：Client 调用 `MountLocalDiskSegment` RPC 向 Master 注册
3. **换出决策**：Master `EvictionThread` 监控内存，选择对象推入换出队列
4. **换出执行**：Client 通过心跳获取列表，调用 `BatchOffload()` 写入 SSD，元数据从 MEMORY 变为 DISK
5. **换入执行**：Client 按需调用 `BatchGet()` / `BatchLoad()` 从 SSD 读取数据到临时缓冲区

# Chronos 延时消息架构设计文档

## 1. 概述

Chronos 是 DDMQ 的延时消息服务组件，支持延时消息、循环消息、指数退避消息等多种延时投递模式。采用 RocketMQ + RocksDB 的混合存储架构，通过时间轮扫描机制实现消息的定时投递。

### 1.1 设计思路：延迟生产（Delayed Publishing）

Chronos 采用**延迟生产**方案，区别于消息队列原生的"延迟可见"模式：

| 方案 | 原理 | 代表实现 |
|------|------|----------|
| **延迟可见** | 消息已在目标队列中，Broker 控制到期后才对消费者可见 | Pulsar 延时投递 |
| **Broker 内部延迟生产** | Broker 将消息转存到内部 Topic，到期后重新投递到目标 Topic | RocketMQ 4.x（SCHEDULE_TOPIC_XXXX，固定 18 级）、RocketMQ 5.x（TimerWheel，任意延时） |
| **独立服务延迟生产** | 消息先存储在独立服务中，到期后重新写入目标 Topic | Chronos |

**延迟生产的优势**：
- 支持任意延时时间（不受固定延时级别限制）
- 支持消息取消（通过墓碑机制）
- 延时时间可以精确到秒级
- 适合长延时场景（小时到天级）

### 1.2 核心技术选型

```
┌─────────────────────────────────────────────────────────────┐
│                      Chronos 技术栈                          │
├─────────────────────────────────────────────────────────────┤
│  消息暂存层    │  RocketMQ Inner Topic（持久化、可回溯）      │
├─────────────────────────────────────────────────────────────┤
│  时间索引层    │  RocksDB（利用 Key 有序性构建持久化时间轮）   │
├─────────────────────────────────────────────────────────────┤
│  协调层        │  ZooKeeper（Master 选举、元数据同步）        │
└─────────────────────────────────────────────────────────────┘
```

## 2. 整体架构

```
                              ┌─────────────────────────────────────────┐
                              │              Zookeeper                  │
                              │  - Master 选举                          │
                              │  - seekTimestamp 同步                   │
                              │  - offset 元数据存储                    │
                              └──────────────────┬──────────────────────┘
                                                 │
        ┌────────────────────────────────────────┼────────────────────────────────────────┐
        │                                        │                                        │
        ▼                                        ▼                                        ▼
┌───────────────┐                        ┌───────────────┐                        ┌───────────────┐
│   Chronos 0   │                        │   Chronos 1   │                        │   Chronos 2   │
│   (Master)    │                        │   (Backup)    │                        │   (Backup)    │
│               │                        │               │                        │               │
│ innerGroup:   │                        │ innerGroup:   │                        │ innerGroup:   │
│ cg_xxx_0      │                        │ cg_xxx_1      │                        │ cg_xxx_2      │
└───────┬───────┘                        └───────┬───────┘                        └───────┬───────┘
        │                                        │                                        │
        ▼                                        ▼                                        ▼
┌───────────────┐                        ┌───────────────┐                        ┌───────────────┐
│   RocksDB     │                        │   RocksDB     │                        │   RocksDB     │
│   (本地)      │                        │   (本地)      │                        │   (本地)      │
└───────────────┘                        └───────────────┘                        └───────────────┘
        ▲                                        ▲                                        ▲
        │                                        │                                        │
        └────────────────────────────────────────┼────────────────────────────────────────┘
                                                 │
                                    各自独立全量消费（不同消费组）
                                                 │
                              ┌──────────────────┴──────────────────┐
                              │     RocketMQ Inner Topic            │
                              │     (延时消息暂存)                   │
                              └──────────────────┬──────────────────┘
                                                 │
                                                 │
                              ┌──────────────────┴──────────────────┐
                              │           PProxy                     │
                              │     (生产者代理)                     │
                              └──────────────────┬──────────────────┘
                                                 │
                                            业务生产者
```

## 3. 消息类型 (MsgTypes)

| 类型 | 值 | 说明 | 使用场景 |
|------|-----|------|----------|
| `TOMBSTONE` | 0 | 墓碑消息 | 取消已发送的延时消息 |
| `REAL_TIME` | 1 | 实时消息 | 不需要延时，立即投递 |
| `DELAY` | 2 | 普通延时消息 | 指定固定延时时间，一次性投递 |
| `LOOP_DELAY` | 3 | 循环延时消息 | 按固定间隔周期性投递 |
| `LOOP_EXPONENT_DELAY` | 4 | 指数循环延时消息 | 按指数递增间隔投递 (1s→2s→4s→8s) |

### 典型使用场景

- **DELAY**: 订单创建后 30 分钟检查支付状态
- **TOMBSTONE**: 用户支付成功后，取消"未支付自动取消"的延时消息
- **LOOP_DELAY**: 每小时定时同步数据
- **LOOP_EXPONENT_DELAY**: 消息消费失败后的退避重试

## 4. 核心设计原理

### 4.1 基于 RocksDB 的持久化时间轮

Chronos 利用 **RocksDB 的 Key 有序性**构建持久化时间轮：

```
RocksDB Key 设计（按字典序自动排序）：
┌─────────────────────────────────────────────────────────────────┐
│  Key = timestamp-type-expire-times-timed-interval-uuid          │
│         ↑                                                       │
│     触发时间戳（秒级）                                            │
└─────────────────────────────────────────────────────────────────┘

存储示例（自动按 timestamp 排序）：
┌─────────────────────────────────────────────────────────────────┐
│  1700000100-2-...-uuid1  →  消息体1  (T=100)                    │
│  1700000100-2-...-uuid2  →  消息体2  (T=100)                    │
│  1700000100-3-...-uuid3  →  消息体3  (T=100)                    │
│  1700000101-2-...-uuid4  →  消息体4  (T=101)                    │
│  1700000102-2-...-uuid5  →  消息体5  (T=102)                    │
│  ...                                                            │
└─────────────────────────────────────────────────────────────────┘
```

**时间轮扫描机制**：

Push Worker 通过 RocksDB 的 `seek()` 操作，精准定位当前秒级需要触发的消息：

```java
// 定位到当前时间戳的起始位置
RocksIterator it = RDB.newIterator();
it.seek(KeyUtils.genSeekKey(seekTimestamp));  // seek("1700000100")

// 遍历当前时间戳的所有消息
while (it.isValid() && isCurrentTimestamp(it.key())) {
    processAndSend(it.value());
    it.next();
}

// 递增时间戳，处理下一秒
seekTimestamp++;
```

**设计优势**：
- O(1) 时间复杂度定位到期消息（利用 seek）
- 无需遍历全量数据
- 天然支持持久化，重启后可恢复

### 4.2 消息写入流程

```
业务生产者
    │
    ▼
┌─────────┐
│ PProxy  │ ──► 识别为延时消息，路由到 Inner Topic
└────┬────┘
     │
     ▼
┌─────────────────────────┐
│  RocketMQ Inner Topic   │  ◄── 延时消息暂存区（持久化保障）
│  (R_xxx_chronos_inner)  │
└───────────┬─────────────┘
            │
            │  MqPullService 拉取
            ▼
┌─────────────────────────────────────────────────────┐
│                    Chronos                          │
│  ┌─────────────────────────────────────────────┐   │
│  │         checkAndPutToDefaultCF()            │   │
│  │                                             │   │
│  │   if (timestamp > seekTimestamp) {          │   │
│  │       // 到期时间在未来                      │   │
│  │       写入 RocksDB  ───────────────────►    │   │
│  │   } else {                                  │   │
│  │       // 已到期或即将到期                    │   │
│  │       触发直投模式 ─────────────────────►   │   │
│  │   }                                         │   │
│  └─────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────┘
```

### 4.3 直投模式（关键优化）

当接收到的延时消息**已到期或延时时间很短**时，Chronos 判断不需要将其写入 RocksDB 持久化，而是触发**直投模式**，直接将其推送到目标 Topic。

```java
// Batcher.java - 直投模式判断
public boolean checkAndPutToDefaultCF(InternalKey internalKey, ...) {
    lock.lock();
    try {
        if (KeyUtils.afterSeekTimestamp(internalKey.getTimestamp())) {
            // 到期时间 > 当前扫描时间 → 写入 RocksDB
            putToDefaultCF(...);
            return true;
        }
        // 到期时间 ≤ 当前扫描时间 → 不写入，返回 false 触发直投
        return false;
    } finally {
        lock.unlock();
    }
}

// MqPullService.java - 直投处理
if (BATCHER.checkAndPutToDefaultCF(internalKey, ...)) {
    return;  // 已写入 RocksDB，等待扫描
}
// 直投模式：跳过 RocksDB，直接发送
putToBlockingQueue(internalKey, internalValue);
```

**直投模式的优势**：
- 减少 RocksDB 写入压力
- 降低消息投递延迟
- 避免短延时消息被"错过"

### 4.4 消息投递流程

```
┌─────────────────────────────────────────────────────┐
│                    Chronos                          │
│                                                     │
│   seekTimestamp = 100                               │
│         │                                           │
│         ▼                                           │
│   ┌─────────────┐                                   │
│   │  RocksDB    │  RocksIterator.seek("100")        │
│   │  ┌───────┐  │                                   │
│   │  │ T=100 │──┼──► 扫描当前时间戳的所有消息        │
│   │  │ T=100 │  │                                   │
│   │  │ T=100 │  │                                   │
│   │  └───────┘  │                                   │
│   └─────────────┘                                   │
│         │                                           │
│         ▼                                           │
│   发送到目标 Topic (通过 PProxy)                     │
│         │                                           │
│         ▼                                           │
│   seekTimestamp++ (101)                             │
│         │                                           │
│         ▼                                           │
│   上报 seekTimestamp 到 ZK                          │
└─────────────────────────────────────────────────────┘
```

### 4.5 墓碑机制（消息取消）

通过写入**墓碑记录**实现消息取消——这是消息队列原生延时难以做到的关键能力：

```
取消流程：
┌─────────────────────────────────────────────────────────────────┐
│  1. 业务发送取消请求，携带原消息的 uniqDelayMsgId               │
│                                                                 │
│  2. Chronos 创建墓碑消息（TOMBSTONE 类型）                       │
│     Key: timestamp-0-...-original_uuid                          │
│     Value: { uniqDelayMsgId: "原消息ID", topic: "原Topic" }     │
│                                                                 │
│  3. 扫描时检测墓碑                                               │
│     - 先读取墓碑，记录需取消的消息 ID                            │
│     - 遇到被取消的消息时，跳过发送                               │
└─────────────────────────────────────────────────────────────────┘
```

```java
// MqPushService.java - 墓碑检测
if (internalKey.getType() == MsgTypes.TOMBSTONE.getValue()) {
    // 记录需要取消的消息 ID
    needCancelMap.put(uniqDelayMsgId, tombstoneKey);
    continue;
}

// 检查当前消息是否被取消
if (needCancelMap.containsKey(uniqDelayMsgId)) {
    LOGGER.info("cancel message, dMsgId:{}", dMsgId);
    continue;  // 跳过，不发送
}
```

## 5. 高可用设计

### 5.1 Master-Backup 模式

```yaml
# 配置示例
clusterName: test
groupName: group_0          # 同一 group 内选举 Master
innerGroup: cg_xxx_0        # 每个节点使用不同的消费组
```

**关键设计点**：

- **groupName 相同**：通过 ZooKeeper 进行 Master 选举，同一 group 内只有一个 Master
- **innerGroup 不同**：每个节点使用独立的消费组，实现各自全量消费

### 5.2 数据冗余

```
┌─────────────────────────────────────────────────────────────────┐
│                     RocketMQ Inner Topic                        │
│                     (消息持久化层 - 数据源)                      │
└─────────────────────────────────────────────────────────────────┘
                    │           │           │
         独立消费组  │           │           │  独立消费组
         cg_xxx_0   │           │           │  cg_xxx_2
                    ▼           ▼           ▼
              ┌─────────┐ ┌─────────┐ ┌─────────┐
              │ RocksDB │ │ RocksDB │ │ RocksDB │
              │ (全量)  │ │ (全量)  │ │ (全量)  │
              │ Node 0  │ │ Node 1  │ │ Node 2  │
              └─────────┘ └─────────┘ └─────────┘
```

每个 Chronos 节点都有完整的数据副本，故障切换时无需从 MQ 重新拉取。

### 5.3 ZooKeeper 元数据同步机制

ZooKeeper 存储两类关键元数据，用于 Master-Backup 之间的状态同步：

```
ZooKeeper 元数据结构：
/chronos
├── /master                    # Master 选举路径
│   └── /group_0              # LeaderSelector 节点
└── /meta                      # 元数据路径
    ├── /offsets              # 消费位点 Map<qid, offset>
    └── /seektimestamp        # 扫描时间戳
```

#### 5.3.1 offset 元数据（消费位点同步）

**存储内容**：Master 消费 Inner Topic 各个 Queue 的消费位点

```json
// /chronos/meta/offsets
{
  "qid_0": 12345,
  "qid_1": 12340,
  "qid_2": 12350
}
```

**同步流程**：

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Master 节点                                    │
│                                                                          │
│   1. 消费 Inner Topic 消息                                               │
│   2. 定期上传消费位点到 ZK                                                │
│      uploadOffsetsToZk() → ZK:/chronos/meta/offsets                     │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    │ ZK Watch 机制
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                           Backup 节点                                    │
│                                                                          │
│   1. 监听 ZK offset 变化，更新本地 zkQidOffsets                          │
│   2. 消费消息时检查：                                                     │
│      if (msg.getOffset() > zkQidOffset) {                               │
│          failOffsets.add(msg.getOffset());  // 不处理，等待重投          │
│          continue;                                                       │
│      }                                                                   │
│   3. 确保 Backup 消费进度 ≤ Master 消费进度                              │
└─────────────────────────────────────────────────────────────────────────┘
```

**设计目的**：

| 目的 | 说明 |
|------|------|
| **Backup 进度控制** | 确保 Backup 不会消费超过 Master 已处理的消息 |
| **故障切换一致性** | 新 Master 接管时，知道从哪个 offset 继续处理 |
| **避免数据不一致** | 防止 Backup 超前消费导致切换后重复/遗漏消息 |

#### 5.3.2 seekTimestamp 元数据（扫描进度同步）

**存储内容**：Master 当前扫描到的时间戳（秒级）

```
// /chronos/meta/seektimestamp
1700000100
```

**同步流程**：

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Master 节点                                    │
│                                                                          │
│   1. 扫描 RocksDB，发送到期消息                                          │
│   2. seekTimestamp++ 递增                                                │
│   3. 定期上传到 ZK                                                       │
│      uploadSeekTimestampToZk() → ZK:/chronos/meta/seektimestamp         │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    │ ZK Watch 机制
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                           Backup 节点                                    │
│                                                                          │
│   1. 监听 ZK seekTimestamp 变化，更新本地 zkSeekTimestamp                │
│   2. 扫描时检查：                                                         │
│      if (seekTimestamp >= zkSeekTimestamp) {                            │
│          sleep(2s);  // Backup 不能超过 Master 的扫描进度                │
│          return;                                                         │
│      }                                                                   │
└─────────────────────────────────────────────────────────────────────────┘
```

**设计目的**：

| 目的 | 说明 |
|------|------|
| **Backup 扫描限速** | 确保 Backup 扫描进度 ≤ Master，避免重复投递 |
| **故障切换定位** | 新 Master 从 zkSeekTimestamp 位置继续扫描 |
| **数据一致性** | 保证切换前后消息投递的连续性 |

#### 5.3.3 两者的协同作用

```
                    offset 同步                    seekTimestamp 同步
                         │                                │
                         ▼                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                                                                          │
│   Inner Topic ──────► RocksDB ──────► 目标 Topic                        │
│        │                  │                  │                           │
│        │                  │                  │                           │
│    offset 控制        seekTimestamp       投递进度                       │
│    消费进度           控制扫描进度         控制                           │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘

数据流的两个阶段需要分别同步：
1. offset：控制"从 MQ 拉取到 RocksDB"的进度
2. seekTimestamp：控制"从 RocksDB 扫描并投递"的进度
```

**为什么需要两个元数据？**

- **offset**：管理 Inner Topic → RocksDB 的消费进度
- **seekTimestamp**：管理 RocksDB → 目标 Topic 的投递进度

两者共同确保故障切换时：
1. 不会从 MQ 重复消费已写入 RocksDB 的消息
2. 不会重复投递已发送到目标 Topic 的消息

### 5.4 故障切换

```java
// MasterElection.java - 新 Master 必须等待数据同步
while (seekTimestamp < zkSeekTimestamp && zkSeekTimestamp > 0) {
    // 等待本地 seekTimestamp 追上 ZK 上的进度
    TimeUnit.MILLISECONDS.sleep(sleepMs);
}
```

| 故障场景 | 恢复方式 |
|----------|----------|
| Master 挂掉 | Backup 通过 ZK 选举成为新 Master，等待 seekTimestamp 同步后接管 |
| RocksDB 损坏 | 从 RocketMQ Inner Topic 重新消费重建数据 |
| 整个 Group 不可用 | 从 ZK 获取 offset，重新消费 Inner Topic |

## 6. 性能优化策略

Chronos 在 RocksDB 读写路径上做了六项核心性能优化，分别解决写入 IO 次数、CPU 与磁盘的平衡、热数据读取速度、无效磁盘读取、大 value 写放大、过期数据堆积等问题。

### 6.1 批量写入（WriteBatch 合并 IO）

#### 解决的问题

如果每来一条消息就调用一次 `RocksDB.put()`，每次 put 都需要：写 WAL 日志（磁盘写一次）、插入 memtable（内存操作）、fsync 等待磁盘确认。1 万条消息就是 1 万次磁盘 IO。

#### 实现方式

Chronos 使用 RocksDB 的 `WriteBatch` 接口，先在内存里把多条 put 操作攒到一个 WriteBatch 对象里，然后调用一次 `DB.write(writeBatch)` 一起提交。

```java
// Batcher.java - 批量写入 RocksDB
private WriteBatch wb = new WriteBatch();
private volatile int itemNum = 0;

// 触发点1：攒够 10000 条自动刷盘（大流量场景的上限保护）
private void checkFrequency() {
    if (itemNum >= PULL_BATCH_ITEM_NUM) {  // PULL_BATCH_ITEM_NUM = 10000
        flush();
    }
}

// 触发点2：每次 pullMessage() 处理完后强制刷盘（见 MqPullService.java:155）
public void flush() {
    lock.lock();
    try {
        if (itemNum > 0) {
            while (!RDB.writeSync(wb)) {   // 一次性把攒的消息全部写入
                TimeUnit.MILLISECONDS.sleep(200);
            }
            wb.clear();
            itemNum = 0;
        }
    } finally {
        lock.unlock();
    }
}
```

#### 两个 flush 触发时机

| 触发条件 | 代码位置 | 适用场景 |
|---------|---------|---------|
| `itemNum >= 10000` | `Batcher.java:50` | 大流量：多个 pull 线程并发写入，防止 WriteBatch 无限膨胀 |
| 每批 pull 处理完 | `MqPullService.java:155` | 常规/低流量：不管攒了几条，这批消息处理完就立刻刷盘 |

**10000 这个阈值不是"必须等到 10000 条才写"。** 正常情况下每次 `pullMessage()`（最多拉 200 条）处理完就会强制 `flush()`，延迟在毫秒级。10000 只在大流量多线程并发 put 时起到提前刷盘的作用。

#### 效果

10000 条消息只需要 **1 次 WAL 写入 + 1 次 fsync**，而不是 10000 次。磁盘 IO 次数降低了几个数量级。

### 6.2 分级压缩（Compression Per Level）

#### 背景：RocksDB 的 LSM 树分层

RocksDB 的数据从内存到磁盘分了 7 层（Level 0 ~ Level 6）：

```
内存 (memtable) → 写满后 flush 到磁盘
    ↓
Level 0  ← 最新的数据，读写最频繁
Level 1  ← 从 L0 compaction 合并过来
Level 2-4  ← 数据逐渐变"冷"
Level 5-6  ← 最老的数据，很少被读取
```

#### 实现方式

```java
// OptionsConfig.java:85-89
COMPRESSION_TYPES.addAll(Arrays.asList(
    CompressionType.NO_COMPRESSION,      // Level 0 - 不压缩
    CompressionType.NO_COMPRESSION,      // Level 1 - 不压缩
    CompressionType.LZ4_COMPRESSION,     // Level 2 - LZ4 压缩
    CompressionType.LZ4_COMPRESSION,     // Level 3 - LZ4 压缩
    CompressionType.LZ4_COMPRESSION,     // Level 4 - LZ4 压缩
    CompressionType.ZSTD_COMPRESSION,    // Level 5 - ZSTD 压缩
    CompressionType.ZSTD_COMPRESSION)    // Level 6 - ZSTD 压缩
);
```

#### 为什么这样分

| 层级 | 压缩方式 | 原因 |
|------|----------|------|
| L0, L1 | 不压缩 | 这两层是数据写入的"入口"，读写最频繁。不压缩 = 不花 CPU 做压缩/解压，**写入速度最快** |
| L2-L4 | LZ4 | 数据开始变冷。LZ4 是**速度优先**的压缩算法，压缩比不算高但速度极快，CPU 开销很小 |
| L5-L6 | ZSTD | 最冷的数据。ZSTD 压缩比很高（能把数据压到原来的 1/3~1/5），但 CPU 开销大。放在冷数据层，压一次就存着，很少解压 |

#### 调优原则

源码注释（`OptionsConfig.java:72-84`）给出了根据系统资源动态调整的指导：
- **IO 瓶颈**（`%util` 持续 100%）：将 L0、L1 也开启压缩，用 CPU 换 IO
- **CPU 瓶颈**（compaction 线程吃满 CPU）：将更多层设为不压缩，用 IO 换 CPU

#### 效果

热数据不花 CPU 时间在压缩上保证写入速度，冷数据用高压缩比节省磁盘空间。

### 6.3 Row Cache（行级缓存）

#### 解决的问题

RocksDB 读一条数据的正常流程：查 memtable（内存）→ 查 Block Cache → 读磁盘 SST 文件 → 解压 → 返回。每次读磁盘都涉及 IO 操作。

#### 实现方式

```java
// OptionsConfig.java:49
.setRowCache(new LRUCache(1024 * SizeUnit.MB, 16, true, 5))
```

| 参数 | 值 | 含义 |
|------|-----|------|
| 容量 | 1024 MB | 缓存总大小 1GB |
| numShardBits | 16 | 分 16 个 shard（分片） |
| strictCapacityLimit | true | 启用严格容量限制 |
| highPriBitPoolRatio | 5 | LRU 优先级位数 |

#### 工作原理

Row Cache 在读取流程的最前面加了一层缓存，缓存的是**完整的 key-value 对**：

```
查 Row Cache（命中直接返回）→ 查 memtable → 查 Block Cache → 读磁盘
```

命中后直接返回完整数据，不需要去磁盘读文件、不需要解压。

#### 为什么分 16 个 shard

如果只有 1 个 cache，多线程同时读就要互相等锁。分成 16 个独立的分片后，不同线程大概率访问不同分片，**减少锁竞争**，提升并发读取性能。

#### 效果

对于被反复读取的热数据（比如刚写入很快就被扫描到的延迟消息），可以直接从内存返回，避免磁盘 IO。

### 6.4 Bloom Filter（布隆过滤器）

#### 解决的问题

RocksDB 数据存在磁盘上的多个 SST 文件里。查一个 key 时，可能要检查好几个 SST 文件。每检查一个文件就要读一次磁盘。

#### 实现方式

```java
// OptionsConfig.java:67-70
BLOCK_BASED_TABLE_CONFIG
    .setFilter(BLOOM_FILTER)                     // 启用布隆过滤器
    .setCacheIndexAndFilterBlocks(true)           // 把过滤器放到 Block Cache 内存中
    .setPinL0FilterAndIndexBlocksInCache(true);   // L0 层的过滤器永远钉在内存里

// OptionsConfig.java:103
.setOptimizeFiltersForHits(true);                 // 优化正向查询的 filter 性能
```

#### 工作原理

Bloom Filter 是一个**概率型数据结构**，能快速判断"这个 key 肯定不在这个文件里"：

```
查找 key="abc"
  ↓
SST 文件 1 的 Bloom Filter 说：不在 → 跳过（不读磁盘）
SST 文件 2 的 Bloom Filter 说：不在 → 跳过（不读磁盘）
SST 文件 3 的 Bloom Filter 说：可能在 → 读磁盘验证 → 找到了
```

没有 Bloom Filter 的话，3 个文件都要读磁盘。有了之后只需要读 1 个。

#### 三个额外优化

| 配置 | 作用 |
|------|------|
| `setCacheIndexAndFilterBlocks(true)` | 把 Bloom Filter 数据放在 Block Cache 内存里，查 filter 本身也不需要读磁盘 |
| `setPinL0FilterAndIndexBlocksInCache(true)` | L0 层的 filter 永远驻留内存，不会被 LRU 淘汰。因为 L0 是读写最频繁的层 |
| `setOptimizeFiltersForHits(true)` | 当大部分查询都能命中时，优化 filter 的内存布局，减少 CPU 开销 |

#### 效果

大幅减少不必要的磁盘读取，将多次 IO 降为一次。

### 6.5 大消息分片

#### 解决的问题

RocksDB 的 value 如果太大（比如 10KB），会导致：
- **写放大**：compaction 时要搬运整个大 value，IO 开销大
- **读放大**：即使只需要检查这个 key 是否存在，也要把整个大 value 读出来
- **Block Cache 效率低**：一个大 value 可能占满整个 block，挤掉其他小数据

#### 实现方式

写入时拆分（`Batcher.java:122-147`）：

```java
byte[] bytes = strVal.getBytes(Charsets.UTF_8);
if (bytes.length <= MSG_BYTE_BASE_LEN) {        // MSG_BYTE_BASE_LEN = 1000 字节
    // 小消息，直接写入一个 KV 对
    putToDefaultCF(internalKey.genUniqDelayMsgId(), bytes, ...);
} else {
    // 大消息，切成多个 1000 字节的片段分别写入
    List<byte[]> list = ByteUtils.divideArray(bytes, MSG_BYTE_BASE_LEN);
    for (int i = 0; i < list.size(); i++) {
        internalKey.setSegmentNum(list.size());      // 记录总共几片
        internalKey.setSegmentIndex(SEGMENT_INDEX_BASE + i);  // 记录当前第几片
        putToDefaultCF(internalKey.genUniqDelayMsgIdWithSegmentInfoIfHas(),
                       list.get(i), ...);
    }
}
```

读取时重新合并（`MqPushService.java:204-216`）：

```java
if (internalKey.getSegmentNum() > 0) {
    OUTPUT.write(it.value());                        // 追加到缓冲区
    if (还不是最后一个分片) {
        continue;                                     // 继续读下一个分片
    }
    bytes = OUTPUT.toByteArray();                     // 全部分片读完，合并成完整消息
    OUTPUT.reset();
}
```

#### 效果

拆成 1000 字节的小片段后，每个片段在 RocksDB 里都是普通大小的 KV 对，compaction 和缓存都更高效，减少大 value 带来的写放大和读放大。

### 6.6 定时范围删除（DeleteRange）

#### 解决的问题

已经投递完的消息（seekTimestamp 之前的数据）还留在 RocksDB 里没有用了，但会：
- 占用磁盘空间
- 增加 compaction 的工作量（数据越多 compaction 搬运越多）
- 让 SST 文件越来越多，查找时需要检查的文件更多

#### 实现方式

```java
// DeleteBgWorker.java - 每 10 分钟批量删除过期数据
SCHEDULE.scheduleAtFixedRate(() -> {
    byte[] beginKey = String.valueOf(MIN_TIMESTAMP).getBytes();
    // 删除 seekTimestamp - 6小时 之前的数据
    byte[] endKey = String.valueOf(seekTimestamp - SAVE_HOURS_OF_DATA * 3600).getBytes();
    RDB.deleteFilesInRange(CFManager.CFH_DEFAULT, beginKey, endKey);
}, 1, 10, TimeUnit.MINUTES);

// RDB.java:78-81 - 底层调用 RocksDB 的 deleteRange
public static boolean deleteFilesInRange(ColumnFamilyHandle cfh, byte[] beginKey, byte[] endKey) {
    DB.deleteRange(cfh, beginKey, endKey);  // 范围删除，不是逐条删除
}
```

#### deleteRange vs 逐条 delete

| 方式 | 1000 万条过期数据的 IO 开销 |
|------|---------------------------|
| 逐条 `delete()` | 写 1000 万个 tombstone 标记 = 大量 IO |
| `deleteRange()` | 只写 1 条范围标记 = 几乎零 IO |

`deleteRange(beginKey, endKey)` 直接告诉 RocksDB："这个范围内的数据都不要了"。RocksDB 只需要在 compaction 时把这些范围的数据丢掉就行，不需要为每条数据单独写一个删除标记。

#### 效果

用极小的 IO 开销回收大量过期数据占用的空间，防止数据无限增长。默认保留 6 小时数据。

### 6.7 限流策略（Write Stall）

#### 解决的问题

当写入速度远超过 compaction 速度时，Level 0 的 SST 文件会越堆越多，最终导致读性能急剧下降甚至内存溢出。

#### 实现方式

```java
// OptionsConfig.java:98-99
COLUMN_FAMILY_OPTIONS_DEFAULT
    .setLevel0SlowdownWritesTrigger(dbConfig.getLevel0SlowdownWritesTrigger())  // 默认 30
    .setLevel0StopWritesTrigger(dbConfig.getLevel0StopWritesTrigger());         // 默认 50
```

| 阶段 | 触发条件 | 行为 |
|------|---------|------|
| 正常写入 | L0 文件数 < 30 | 全速写入，不限制 |
| 减速写入 | L0 文件数 = 30 | RocksDB 自动降低写入速率，给 compaction 追赶的时间 |
| 停止写入 | L0 文件数 = 50 | 完全阻塞写入，直到 compaction 将 L0 文件数降下来 |

配合 35 个后台 compaction 线程（`maxBackgroundCompactions`）和 10 个 flush 线程（`maxBackgroundFlushes`），尽量减少 Write Stall 发生的概率。

### 6.8 性能优化总结

| 优化机制 | 解决什么问题 | 核心原理 | 对应代码 |
|---------|------------|---------|---------|
| 批量写入 | 逐条写太慢（IO 次数多） | 攒一批一起写，1 次 IO 替代上万次 | `Batcher.java:50-72` |
| 分级压缩 | CPU 和磁盘资源平衡 | 热数据不压缩（快），冷数据重压缩（省空间） | `OptionsConfig.java:85-89` |
| Row Cache | 频繁读磁盘慢 | 1GB 内存缓存热点 KV，命中直接返回 | `OptionsConfig.java:49` |
| Bloom Filter | 查 key 要扫多个 SST 文件 | 快速排除"肯定不在这个文件"的情况 | `OptionsConfig.java:67-70` |
| 大消息分片 | 大 value 导致写放大/读放大 | 拆成 1000 字节小段分别存储 | `Batcher.java:122-147` |
| 定时范围删除 | 过期数据越堆越多 | deleteRange 一次标记删除整个时间范围 | `RDB.java:78-81` |
| Write Stall 限流 | L0 文件堆积导致读性能下降 | L0 文件过多时自动减速/停写 | `OptionsConfig.java:98-99` |

## 7. 服务生命周期

### 7.1 启动流程

Chronos 启动时按严格顺序初始化各组件（`ChronosStartup.java`），任何一步失败都会阻止后续组件启动：

```
启动顺序（不可调换）：
┌─────────────────────────────────────────────────────────────────┐
│  1. ConfigManager.initConfig()      加载 chronos.yaml 配置      │
│  2. MetricService.init()            初始化监控指标上报            │
│  3. RDB.init(dbPath)                打开 RocksDB 数据库          │
│  4. ZkUtils.init()                  连接 ZooKeeper              │
│  5. MetaService.load()              从本地文件加载 seekTimestamp  │
│  6. MasterElection                  Master 选举或单机模式        │
│  7. PullWorker.start()              启动消息拉取线程（可配置关闭）│
│  8. PushWorker.start()              启动消息推送线程（可配置关闭）│
│  9. DeleteBgWorker.start()          启动后台删除线程（可配置关闭）│
│ 10. NettyHttpServer.start()         启动 HTTP 管理接口（端口2222）│
└─────────────────────────────────────────────────────────────────┘
```

启动完成后主线程通过 `CountDownLatch` 阻塞等待，直到收到关闭信号。

### 7.2 优雅关闭

通过 JVM Shutdown Hook 注册关闭流程，确保数据不丢失：

```
关闭顺序（与启动相反）：
┌─────────────────────────────────────────────────────────────────┐
│  1. NettyHttpServer.stop()          停止接受新的 HTTP 请求       │
│  2. PullWorker.stop()               停止拉取，等待当前批次完成   │
│  3. PushWorker.stop()               停止推送，等待发送队列清空   │
│  4. DeleteBgWorker.stop()           停止后台删除（shutdownNow）  │
│  5. MqConsumeStatService.stop()     上传最终 offset 到 ZK       │
│  6. ZkUtils.close()                 关闭 ZK 连接                │
│  7. RDB.close()                     关闭 RocksDB                │
│  8. CountDownLatch.countDown()      释放主线程                   │
│  9. Log4j2 shutdown                 关闭日志系统                 │
└─────────────────────────────────────────────────────────────────┘
```

### 7.3 单机模式 vs 集群模式

通过 `standAlone` 配置切换：

| 模式 | 配置 | Master 选举 | ZK 依赖 | 适用场景 |
|------|------|-------------|---------|----------|
| 集群模式 | `standAlone: false` | Curator LeaderSelector | 必须 | 生产环境 |
| 单机模式 | `standAlone: true` | 跳过，直接设为 MASTERING | 仅元数据 | 开发/测试 |

## 8. 双线程池投递架构

Chronos 的消息投递使用**两个独立的线程池**，分别处理不同来源的消息（`MqPushService.java`）：

```
                    ┌──────────────────────────────────────────────────┐
                    │               MqPushService                       │
                    │                                                   │
  RocksDB 扫描 ───►│   pushThreadPool (50 线程)                        │
  到期消息          │   队列容量: 100,000                               │──► PProxy ──► 目标 Topic
                    │   拒绝策略: 阻塞等待（put）                       │
                    │                                                   │
  直投消息   ─────►│   directPushThreadPool (50 线程)                   │
  (跳过 RocksDB)   │   队列容量: 100,000                               │──► PProxy ──► 目标 Topic
                    │   拒绝策略: 阻塞等待（put）                       │
                    └──────────────────────────────────────────────────┘
```

**为什么需要两个线程池？**

- **隔离性**：直投消息（已到期）不会被大量 RocksDB 扫描消息阻塞
- **优先级**：直投消息通常更紧急（已到期），需要独立的处理通道
- **背压控制**：两个队列各自独立的容量控制，互不影响

## 9. 消息格式与编码

### 9.1 InternalKey 结构

消息在 RocksDB 中的 Key 由多个字段拼接而成：

| 字段 | 说明 | 示例 |
|------|------|------|
| `timestamp` | 触发时间戳（秒） | `1700000100` |
| `type` | 消息类型 | `2`（DELAY） |
| `expire` | 过期时间 | `1700086500` |
| `times` | 最大循环次数 | `10` |
| `timed` | 已执行次数 | `3` |
| `interval` | 循环间隔 | `3600` |
| `uuid` | 唯一标识 | `uuid-xxxx` |
| `segmentNum` | 分片总数 | `3`（大消息时） |
| `segmentIndex` | 当前分片索引 | `0`（基数 10000） |

### 9.2 InternalValue 编码

消息体使用 JSON 序列化，字段名缩写以节省存储空间：

```json
{
  "a": "order_timeout_topic",    // topic  → "a"
  "b": "{\"orderId\":123}",      // body   → "b"
  "c": 1700000000,               // createTime → "c"
  "d": "tagA",                   // tags   → "d"
  "e": {"key1": "val1"}          // properties → "e"
}
```

### 9.3 取消消息体（CancelWrap）

```json
{
  "uniqDelayMsgId": "原消息的唯一ID",
  "topic": "原消息的目标Topic"
}
```

## 10. 关键设计细节

### 10.1 时间戳作为隐式状态

Chronos 不维护每条消息的"已发送/未发送"状态，而是使用 `seekTimestamp` 作为分界线：

```
┌─────────────────────────────────────────────────────────────────┐
│                     RocksDB 数据分布                             │
├─────────────────┬─────────────────────┬─────────────────────────┤
│    已删除       │   已处理，待删除     │      待处理             │
│  < T - 6h      │   T - 6h ~ T        │      > T               │
│                │                      │       ↑                │
│                │                      │  seekTimestamp        │
└─────────────────┴─────────────────────┴─────────────────────────┘
```

**优点**：避免频繁更新状态带来的写放大

### 10.2 锁机制保证一致性

`Batcher.lock` 同时保护：
- 消息写入 RocksDB
- seekTimestamp 递增
- 直投模式判断

确保"判断是否写入"和"seekTimestamp 递增"不会交错执行，避免消息丢失或重复。

### 10.3 并发控制全景

Chronos 使用多种并发原语协同工作：

| 机制 | 保护对象 | 所在组件 |
|------|----------|----------|
| `volatile` | seekTimestamp、zkSeekTimestamp、Worker 停止标志 | MetaService、各 Worker |
| `ReentrantLock` | WriteBatch、seekTimestamp 递增、直投判断 | Batcher |
| `BlockingQueue` | 直投消息缓冲（容量 5,000） | MqPullService |
| `ConcurrentHashMap` | ZK 消费位点缓存 | MetaService |
| `CountDownLatch` | 主线程阻塞、Worker 优雅关闭 | ChronosStartup、PushWorker |
| 双重检查锁 | 单例初始化 | PullWorker、PushWorker、Batcher 等 |

### 10.4 循环消息处理

```java
// MqPushService.java - 循环消息自动续期
if (internalKey.getType() == MsgTypes.LOOP_DELAY.getValue()
        || internalKey.getType() == MsgTypes.LOOP_EXPONENT_DELAY.getValue()) {
    // 计算下一次触发时间
    final InternalKey nextInternalKey = new InternalKey(internalKey).nextUniqDelayMsgId();
    if (!KeyUtils.isInvalidMsg(nextInternalKey)) {
        // 写入下一周期的消息
        batcher.putToDefaultCF(nextInternalKey.genUniqDelayMsgId(), it.value(), ...);
    }
}
```

## 11. RocksDB 存储参数全览

> 各优化机制的详细原理和代码分析见第 6 章「性能优化策略」。本节汇总所有 RocksDB 配置参数。

### 11.1 DBOptions 参数（`OptionsConfig.java`）

| 参数 | 值 | 说明 |
|------|-----|------|
| `maxBackgroundFlushes` | 10 | 后台 memtable flush 线程数 |
| `maxBackgroundCompactions` | 35 | 后台 compaction 线程数 |
| `baseBackgroundCompactions` | 5 | 基础 compaction 线程数 |
| `maxSubcompactions` | 10 | 单次 compaction 内部的并行子任务数 |
| `maxOpenFiles` | 2,048 | 最大打开 SST 文件句柄数 |
| `rowCache` | 1,024 MB (16 shards) | LRU 行级缓存，见 6.3 节 |

### 11.2 ColumnFamilyOptions 参数

| 参数 | 值 | 说明 |
|------|-----|------|
| `writeBufferSize` | 128 MB | 单个 memtable 大小，写满后触发 flush |
| `maxWriteBufferNumber` | 10 | 最大未 flush 的 memtable 数量 |
| `level0SlowdownWritesTrigger` | 30 | L0 文件数达到此值时写入减速，见 6.7 节 |
| `level0StopWritesTrigger` | 50 | L0 文件数达到此值时停止写入，见 6.7 节 |
| `targetFileSizeBase` | 128 MB | L1-L6 层单个 SST 文件大小 |
| `maxBytesForLevelBase` | 512 MB | L1 层数据总量上限，超过触发 compaction |
| `compressionPerLevel` | NO/NO/LZ4/LZ4/LZ4/ZSTD/ZSTD | 分层压缩策略，见 6.2 节 |
| `prefixExtractor` | FixedLength(10) | 10 字节前缀提取，恰好覆盖秒级时间戳 |
| `optimizeFiltersForHits` | true | 优化正向查询的 bloom filter 性能 |

### 11.3 BlockBasedTableConfig 参数

| 参数 | 值 | 说明 |
|------|-----|------|
| `filter` | BloomFilter | 启用布隆过滤器，见 6.4 节 |
| `cacheIndexAndFilterBlocks` | true | index 和 filter 放入 Block Cache |
| `pinL0FilterAndIndexBlocksInCache` | true | L0 的 filter 常驻内存不淘汰 |

### 11.4 ReadOptions / WriteOptions

| 选项 | 值 | 说明 |
|------|-----|------|
| `prefixSameAsStart` | true | seek 时只扫描相同前缀的 key，配合 10 字节前缀提取器使用 |
| `WRITE_OPTIONS_SYNC.sync` | true | 同步写，fsync 保证持久化后才返回 |
| `WRITE_OPTIONS_ASYNC.sync` | false | 异步写，不等 fsync，吞吐更高但可能丢数据 |

前缀长度设为 10 字节恰好覆盖秒级时间戳（如 `1700000100`），配合 `prefixSameAsStart` 读选项，使 `seek()` 操作高效定位到特定秒的消息。

## 12. 监控指标体系

### 12.1 指标列表

Chronos 通过 `MetricService` 上报以下指标，每 10 秒采集一次：

| 指标名 | 类型 | 维度 | 说明 |
|--------|------|------|------|
| `chronos.pull.qps` | Rate | topic, action, type, result | 消息拉取速率 |
| `chronos.write.qps` | Rate | topic, action, type, to, result | RocksDB 写入速率 |
| `chronos.write.split.qps` | Rate | topic, action, type | 大消息分片写入速率 |
| `chronos.push.qps` | Rate | topic, type, from, result | 消息推送速率（OK/FAIL） |
| `chronos.push.merge.qps` | Rate | topic | 分片消息合并速率 |
| `chronos.push.latency.us` | Percentile | topic | 推送延迟（P50/P75/P95/P99/P100）|
| `chronos.seek.latency.sec` | Percentile | role | seekTimestamp 与当前时间差值 |
| `chronos.msg.size` | Percentile | topic | 消息体大小分布 |

### 12.2 关键维度枚举

- **MetricMsgAction**：`ADD`、`CANCEL`、`UNKNOWN`
- **MetricMsgType**：`DELAY`、`LOOP_DELAY`、`LOOP_EXPONENT_DELAY`、`UNKNOWN`
- **MetricMsgToOrFrom**：`DB`（从 RocksDB）、`SEND`（直投）、`UNKNOWN`
- **MetricPushMsgResult**：`OK`、`FAIL`

### 12.3 指标输出

指标写入 `logs/metric.log`，通过异步 Appender 输出，每小时滚动，保留 1 天。可对接外部监控系统（Prometheus/Grafana）采集。

## 13. 备份与恢复

### 13.1 备份机制

通过 RocksDB 的 `BackupEngine` 实现增量备份（`BackupDB.java`）：

```
备份流程：
┌──────────────────────────────────────────────────────┐
│  1. 检查 backuping 标志（防止并发备份）               │
│  2. 创建 BackupEngine 实例                           │
│  3. 对当前 RocksDB 创建快照（不触发 flush）          │
│  4. 快照写入 dbPathBackup 目录                       │
│  5. 记录备份 ID 和时间戳                             │
│  6. 释放 backuping 标志                              │
└──────────────────────────────────────────────────────┘

恢复流程：
┌──────────────────────────────────────────────────────┐
│  1. 检查 restoring 标志（防止并发恢复）               │
│  2. 从最新备份恢复到 dbPathRestore 目录               │
│  3. 保留 WAL 日志文件                                │
│  4. 释放 restoring 标志                              │
└──────────────────────────────────────────────────────┘
```

### 13.2 触发方式

通过 HTTP 接口触发：`GET http://<host>:2222/chronos/backup`

该接口会先执行备份，再执行恢复，返回操作状态。

## 14. HTTP 管理接口

Chronos 内嵌 Netty HTTP Server（端口 2222），提供运维管理能力：

| 端点 | 方法 | 说明 |
|------|------|------|
| `/chronos/backup` | GET | 触发 RocksDB 备份与恢复 |

**Netty 线程模型**：
- Boss Group：1 线程（接受连接）
- Worker Group：CPU 核心数个线程（处理请求）

> 该接口可扩展支持更多运维操作（如健康检查、指标查询、动态配置等）。

## 15. 日志分类体系

Chronos 将不同类型的日志输出到独立文件，便于故障排查：

| 日志文件 | 内容 | 滚动策略 | 保留时间 |
|----------|------|----------|----------|
| `logs/carrera.log` | 主应用日志 | 每小时 | 默认 |
| `logs/error.log` | ERROR/WARN 级别 | 每天 | 1 天 |
| `logs/switch.log` | Master/Backup 状态切换 | 每小时 | 30 天 |
| `logs/metric.log` | 监控指标输出 | 每小时 | 1 天 |
| `logs/backupRestore.log` | 备份恢复操作 | 每小时 | 30 天 |

**关键日志 Logger**：
- `SwitchLogger`：记录 Master ↔ Backup 切换事件（异步写入）
- `MetricLogger`：记录指标数据（异步写入）
- `BackupRestoreLogger`：记录备份恢复操作（异步写入）

日志级别可通过环境变量 `LOG_CARRERA_LEVEL` 动态调整。

## 16. 错误处理与重试

### 16.1 各层级重试策略

| 层级 | 错误场景 | 重试策略 |
|------|----------|----------|
| Pull 层 | JSON 解析失败 | 跳过该消息，记录错误日志，ACK 该消息 |
| Pull 层 | 网络超时/空响应 | sleep 500ms 后重试 |
| Write 层 | RocksDB 写入失败 | sleep 200ms 后重试 |
| Push 层 | 发送到目标 Topic 失败 | 客户端重试 2 次，超时 3000ms |
| Push 层 | 线程池队列满 | 阻塞等待（blocking put），不丢弃 |
| ZK 层 | ZK 连接失败 | 指数退避重试（10ms~1000ms，最多 5 次） |

### 16.2 消息不丢保障

```
消息从 Inner Topic 到目标 Topic 的可靠性保障链：
┌──────────────────────────────────────────────────────────────┐
│  1. Inner Topic 持久化保障消息源不丢                          │
│  2. 消费失败的消息不 ACK，由 MQ 重投                         │
│  3. RocksDB 同步写入（fsync=true），保障写入持久化            │
│  4. Push 失败不会递增 seekTimestamp，下次重新扫描              │
│  5. 关闭时上传最终 offset 到 ZK，避免重启后重复消费           │
└──────────────────────────────────────────────────────────────┘
```

## 17. 注意事项与限制

### 17.1 消息投递语义

| 语义 | 支持情况 | 说明 |
|------|----------|------|
| At-Least-Once | ✅ 支持 | 可能重复投递 |
| Exactly-Once | ❌ 不支持 | 业务需自行实现幂等 |

**重复投递场景**：
- 消息发送成功，但 Chronos 在 seekTimestamp++ 之前崩溃
- 重启后从上次 seekTimestamp 重新扫描，导致重复发送

**建议**：业务消费端必须实现幂等处理

### 17.2 延时精度

- 时间精度：**秒级**（seekTimestamp 以秒为单位递增）
- 扫描间隔：取决于处理速度，通常 < 1 秒
- 不适合毫秒级精度要求的场景

### 17.3 适用场景

| 场景 | 是否适合 | 说明 |
|------|----------|------|
| 长延时（小时~天级） | ✅ 非常适合 | 核心设计目标 |
| 需要取消延时消息 | ✅ 非常适合 | 墓碑机制支持 |
| 循环/周期性任务 | ✅ 适合 | 内置 LOOP_DELAY 支持 |
| 退避重试 | ✅ 适合 | LOOP_EXPONENT_DELAY |
| 毫秒级延时 | ❌ 不适合 | 仅支持秒级精度 |
| 超高吞吐（百万级/秒） | ⚠️ 需评估 | RocksDB 写入有瓶颈 |

### 17.4 容量规划

| 组件 | 存储内容 | 容量考虑 |
|------|----------|----------|
| RocketMQ Inner Topic | 原始延时消息 | 根据消息量和保留时间规划 |
| RocksDB | 时间索引 + 消息体 | 本地磁盘容量，保留 6 小时数据 |
| ZooKeeper | 元数据 | seekTimestamp、offset，数据量小 |

### 17.5 消息取消限制

- 只能取消**尚未投递**的消息
- 取消消息需要知道原消息的 `uniqDelayMsgId`
- 循环消息取消后，后续所有周期都会被取消

### 17.6 运维注意事项

1. **监控指标**
   - `seekTimestamp` 与当前时间的差值（延迟监控，正常应 < 1s）
   - RocksDB 磁盘使用量
   - 消息投递成功率
   - Master/Backup 状态

2. **故障排查**
   - 检查 ZK 连接状态
   - 检查 Master/Backup 状态
   - 检查 seekTimestamp 是否正常递增
   - 检查 RocksDB 是否有写入阻塞（level0 文件数）

3. **扩容/缩容**
   - 新增节点：配置新的 innerGroup，自动从 Inner Topic 消费
   - 缩容：确保剩余节点能承担流量后再下线

## 18. 配置参考

```yaml
# chronos.yaml 关键配置
clusterName: production
groupName: group_0
standAlone: false          # 是否单机模式

dbConfig:
  dbPath: "/data/chronos/rocksdb"
  seekTimestampPath: "/data/chronos/seektimestamp"

  # RocksDB 性能调优
  maxBackgroundFlushes: 10
  maxBackgroundCompactions: 35
  writeBufferSize: 128      # MB
  maxWriteBufferNumber: 10
  level0SlowdownWritesTrigger: 30
  level0StopWritesTrigger: 50

pullConfig:
  innerGroup: cg_chronos_inner_0   # 每个节点配置不同！
  innerTopic: R_chronos_inner_0
  threadNum: 10
  pullBatchItemNum: 10000
  msgByteBaseLen: 1000      # 大消息分片阈值

pushConfig:
  pproxyAddrs:
    - pproxy1:9613
    - pproxy2:9613
  batchSendThreadNum: 50

deleteConfig:
  saveHours: 6              # 数据保留时间

zkConfig:
  zkAddrs: "zk1:2181,zk2:2181,zk3:2181"
  masterPathPrefix: "/chronos/master"
  metaPathPrefix: "/chronos/meta"
```

## 19. 架构优缺点总结

### 优点

| 优点 | 说明 |
|------|------|
| **高可用** | 多副本 + 自动 Master 切换，故障秒级恢复 |
| **高性能** | RocksDB 本地存储 + 批量处理 + seek 定位 |
| **数据可靠** | 消息持久化在 RocketMQ，不依赖单点 |
| **灵活取消** | 墓碑机制支持消息取消，原生延时难以实现 |
| **任意延时** | 不受固定延时级别限制 |
| **设计简洁** | 时间戳隐式状态，避免复杂的状态管理 |

### 缺点/限制

| 缺点 | 说明 | 应对方案 |
|------|------|----------|
| **非 Exactly-Once** | 可能重复投递 | 业务实现幂等 |
| **秒级精度** | 不支持毫秒级延时 | 使用原生延时队列 |
| **存储冗余** | 每个节点全量存储 | 合理规划磁盘容量 |
| **取消限制** | 只能取消未投递的消息 | 业务侧做好状态管理 |

## 20. 与其他方案对比

> **注意**：RocketMQ 4.x 和 5.x 的延时消息能力差异较大，需分开对比。

### RocketMQ 4.x 延时

仅支持 **18 个固定延时级别**（1s/5s/10s/30s/1m/2m/3m/4m/5m/6m/7m/8m/9m/10m/20m/30m/1h/2h）。

实现机制：消息写入 `SCHEDULE_TOPIC_XXXX` 内部 Topic，按 delayLevel 分 Queue 存储，`ScheduleMessageService` 定时扫描到期后重投到目标 Topic。

### RocketMQ 5.x 延时

支持**任意延时时间**（可指定精确投递时间戳，默认最大 24h，可配置延长）。

实现机制：引入 **TimerWheel + TimerLog** 时间轮架构，Broker 内部基于时间轮调度，精度可达秒级。

### 对比表

| 特性 | Chronos | RocketMQ 4.x 延时 | RocketMQ 5.x 延时 | Redis 延时队列 |
|------|---------|-------------------|-------------------|----------------|
| 延时精度 | 秒级 | 固定 18 个级别 | 秒级（可指定时间戳） | 毫秒级 |
| 任意延时 | ✅ | ❌ | ✅ | ✅ |
| 最大延时 | 无限制 | 2h（最高级别） | 默认 24h（可配置） | 无限制 |
| 消息取消 | ✅ | ❌ | ❌ | ✅ |
| 循环/退避投递 | ✅ 内置支持 | ❌ | ❌ | 需业务实现 |
| 持久化 | ✅ | ✅ | ✅ | 需配置 |
| 高可用 | ✅ | ✅ | ✅ | 需集群 |
| 长延时支持 | ✅ 优秀 | ❌ 最长 2h | ⚠️ 受配置限制 | ⚠️ 内存压力 |
| 运维复杂度 | 中（独立服务） | 低（Broker 内置） | 低（Broker 内置） | 中 |
| 额外依赖 | RocksDB + ZK | 无 | 无 | Redis 集群 |

### Chronos 的差异化价值

在 RocketMQ 5.x 已支持任意延时的情况下，Chronos 仍有以下独特优势：

- **消息取消**：墓碑机制支持取消未投递的延时消息，RocketMQ 5.x 仍不支持
- **循环投递**：内置 LOOP_DELAY / LOOP_EXPONENT_DELAY，无需业务侧重复发送
- **不受 Broker 版本约束**：基于 RocketMQ 4.x 即可获得任意延时能力，无需升级到 5.x

## 21. TPS 提升方案

当前 Chronos 单 Group 的 TPS 瓶颈在 **10,000 ~ 30,000 msg/s** 左右，主要受三个瓶颈制约：

| 瓶颈 | 根因 | 影响占比 |
|------|------|---------|
| 单线程顺序扫描 | PushWorker 只有 1 个线程，循环调用 `pullFromDefaultCFAndPush()` | ~15% |
| 发送背压阻塞扫描 | `CountDownLatch.await()` 等待所有消息发送完成后才能扫描下一批 | ~78% |
| seekTimestamp 持久化开销 | 每次递增都加锁 + 写文件，形成串行瓶颈 | ~7% |

以下五个方案分别从不同维度突破这些瓶颈。

### 21.1 方案一：扫描与发送解耦

#### 当前问题

扫描线程在调用 `sendConcurrent()` 后，通过 `CountDownLatch.await()` **同步阻塞等待**所有消息发送完成，才开始扫描下一个时间戳：

```java
// MqPushService.java - 当前的同步阻塞模式
private void sendConcurrent(List<DelayMessage> msgs) {
    CountDownLatch cdl = new CountDownLatch(msgs.size());
    for (DelayMessage msg : msgs) {
        pushThreadPool.submit(() -> {
            send(msg);       // 网络发送，耗时 1~5ms
            cdl.countDown();
        });
    }
    cdl.await();  // ← 扫描线程在这里阻塞，等所有消息发完
}
```

假设一个时间戳有 1000 条消息，50 个发送线程，每条发送 2ms：
- 发送总耗时 = 1000 / 50 × 2ms = **40ms**
- 扫描 1000 条消息耗时 = 1000 × 12μs ≈ **12ms**
- 扫描线程有 40ms 在空等，**利用率只有 23%**

#### 改进方案

将扫描和发送拆成**两个独立阶段**，通过一个有界阻塞队列连接：

```
扫描线程                    发送线程池
   │                           │
   ▼                           ▼
┌─────────┐    put()     ┌───────────┐    submit()   ┌──────────┐
│ RocksDB │──────────►   │ 有界队列  │──────────────► │ 50线程   │──► PProxy
│ Iterator│              │ (10000)   │               │ 发送池   │
└─────────┘              └───────────┘               └──────────┘
   │
   ▼
seekTimestamp++（不等发送完成）
```

**核心改动**：去掉 `CountDownLatch.await()`，扫描线程只负责从 RocksDB 读取消息放入队列，发送线程池异步消费队列。

#### 需要注意的问题

- **背压控制**：队列满时扫描线程自然阻塞（`BlockingQueue.put()`），防止内存溢出
- **seekTimestamp 递增时机**：需要确认当前时间戳的所有消息都已入队后才递增
- **错误处理**：发送失败的消息需要有重试机制，不能因为解耦而丢消息

#### 预期效果

扫描线程利用率从 23% 提升到接近 100%，**整体 TPS 提升 3~4 倍**。

### 21.2 方案二：扫描并行化

#### 当前问题

PushWorker 只有 **1 个线程**在循环调用 `pullFromDefaultCFAndPush()`：

```java
// PushWorker.java - 单线程循环
public void run() {
    while (!shouldStop) {
        pushService.pullFromDefaultCFAndPush();  // 一次处理一个时间戳
    }
}
```

RocksDB 的 `prefixSameAsStart` 设置使得每次 `seek()` 只扫描**一个时间戳**（10 字节前缀），然后 `seekTimestamp++`。多个时间戳只能串行处理。

#### 改进方案

利用 RocksDB Key 的时间戳前缀天然分片特性，**按时间戳并行扫描**：

```
                       seekTimestamp = 100, 当前时间 = 105
                                    │
                     ┌──────────────┼──────────────┐
                     ▼              ▼              ▼
              ┌────────────┐ ┌────────────┐ ┌────────────┐
              │  线程 1    │ │  线程 2    │ │  线程 3    │
              │  扫描 T=100│ │  扫描 T=101│ │  扫描 T=102│
              │  (独立     │ │  (独立     │ │  (独立     │
              │  Iterator) │ │  Iterator) │ │  Iterator) │
              └────────────┘ └────────────┘ └────────────┘
                     │              │              │
                     ▼              ▼              ▼
              ┌──────────────────────────────────────────┐
              │            共享发送线程池                   │
              └──────────────────────────────────────────┘
```

每个时间戳分配一个独立的 RocksDB Iterator 和扫描线程，各自独立处理。

#### 为什么可以安全并行

**墓碑消息和被取消的消息在同一个时间戳内。** `cloneTombstoneInternalKey()` 方法复制了原消息的完整 InternalKey，只将 type 改为 TOMBSTONE（0）：

```java
// InternalKey.java:99-103
public InternalKey cloneTombstoneInternalKey() {
    InternalKey tombstoneKey = new InternalKey(this);  // 复制所有字段，包括 timestamp
    tombstoneKey.setType(MsgTypes.TOMBSTONE.getValue()); // 只改 type 为 0
    return tombstoneKey;
}
```

由于 type=0（TOMBSTONE）< type=2/3/4（DELAY/LOOP），在 RocksDB 的字典序排列中，**墓碑消息永远排在同一时间戳的目标消息之前**。因此：

- 每个时间戳内的 `needCancelMap` 是独立的，不需要跨时间戳共享
- 扫描线程先遇到墓碑记录，再遇到被取消的消息，顺序天然正确
- 不同时间戳之间没有墓碑依赖关系，可以安全并行

#### 并行度控制

- 并行窗口 = `当前时间 - seekTimestamp`，通常积压时才需要并行
- 正常情况下 seekTimestamp 接近当前时间，自动退化为单线程
- 可配置最大并行度（如 4~8 个线程），避免 RocksDB 并发读压力过大

#### 预期效果

积压追赶速度提升 **N 倍**（N = 并行线程数），正常运行时无额外开销。

### 21.3 方案三：增加发送线程数

#### 当前问题

发送线程池固定 50 个线程（`batchSendThreadNum = 50`），PProxy 连接池固定 100 个连接（`poolSize = 100`）。当消息量大时，50 个线程成为发送瓶颈。

#### 改进方案

这是最简单的配置级优化，不需要修改代码：

```yaml
# chronos.yaml - 调整前
pushConfig:
  batchSendThreadNum: 50
  poolSize: 100

# chronos.yaml - 调整后
pushConfig:
  batchSendThreadNum: 200
  poolSize: 300
```

#### 调整依据

| 参数 | 调整前 | 调整后 | 依据 |
|------|-------|-------|------|
| `batchSendThreadNum` | 50 | 200 | 发送是 IO 密集型（网络等待），线程数可以远超 CPU 核心数 |
| `poolSize` | 100 | 300 | 连接池需要 ≥ 线程数，确保每个线程都能获取连接 |

#### 注意事项

- **PProxy 承压**：需要确认 PProxy 能承受 200+ 并发连接
- **网络带宽**：线程增加后网络吞吐成为新瓶颈，需监控网卡利用率
- **GC 压力**：更多线程意味着更多对象分配，关注 JVM GC 情况
- **递减收益**：线程数超过一定阈值后，上下文切换开销会抵消并行收益

#### 预期效果

理论上发送吞吐量提升 **2~4 倍**（从 50 线程到 200 线程），但实际受 PProxy 和网络限制。

### 21.4 方案四：多 Group 数据分片

#### 当前问题

单个 Chronos Group 所有消息共享一个 RocksDB 实例、一个扫描线程、一个发送线程池。无论怎么优化单 Group 内部，都有单机瓶颈。

#### 改进方案

在 PProxy 层按 Topic 或 Hash 将消息路由到不同的 Chronos Group，实现**水平扩展**：

```
                            PProxy（路由层）
                                │
               ┌────────────────┼────────────────┐
               │ topic hash     │ topic hash     │ topic hash
               ▼                ▼                ▼
        ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
        │ Group 0     │  │ Group 1     │  │ Group 2     │
        │ (Master +   │  │ (Master +   │  │ (Master +   │
        │  2 Backup)  │  │  2 Backup)  │  │  2 Backup)  │
        │ RocksDB     │  │ RocksDB     │  │ RocksDB     │
        │ Inner Topic │  │ Inner Topic │  │ Inner Topic │
        │ cg_xxx_0    │  │ cg_xxx_1    │  │ cg_xxx_2    │
        └─────────────┘  └─────────────┘  └─────────────┘
               │                │                │
               ▼                ▼                ▼
            目标 Topic       目标 Topic       目标 Topic
```

#### 关键设计

| 设计点 | 方案 |
|-------|------|
| 路由策略 | PProxy 按 Topic 名 hash 取模，同一 Topic 的消息路由到同一 Group |
| Inner Topic | 每个 Group 使用独立的 Inner Topic，互不干扰 |
| 消费组 | 每个 Group 内各节点使用独立消费组（现有设计） |
| 墓碑消息 | 取消请求必须路由到与原消息相同的 Group（按原消息 Topic hash） |
| 扩缩容 | 增加 Group 数需要数据迁移或等待旧 Group 消息自然过期 |

#### 实施步骤

1. **PProxy 改造**：增加延时消息路由逻辑，按 Topic hash 选择目标 Inner Topic
2. **部署新 Group**：每个 Group 独立的 Inner Topic、RocksDB 目录、ZK 路径
3. **配置隔离**：每个 Group 的 `clusterName` 相同，`groupName` 不同

#### 预期效果

**TPS 线性扩展**：N 个 Group 的总 TPS = N × 单 Group TPS。3 个 Group 可以达到 30,000 ~ 90,000 msg/s。

### 21.5 方案五：seekTimestamp 持久化优化

#### 当前问题

每次 `seekTimestamp++` 都要：加 `Batcher.lock` → 递增 → 写文件 → 解锁。这把锁同时保护 WriteBatch 写入和直投判断，导致扫描线程和消费线程互相等待：

```java
// MetaService.java:75-87 - 当前实现
public static void nextSeekTimestamp() {
    Batcher.lock.lock();  // ← 和消费线程抢同一把锁
    try {
        seekTimestamp++;
        // 每次都同步写文件
        boolean result = FileIOUtils.writeFileFromString(
            dbConfig.getSeekTimestampPath(), String.valueOf(seekTimestamp));
    } finally {
        Batcher.lock.unlock();
    }
}
```

#### 改进方案

两个优化点：

**优化 1：异步批量持久化**

seekTimestamp 不需要每次递增都写文件。因为 Chronos 重启后可以从 ZK 获取最后的 seekTimestamp，最多重复扫描几秒的数据（at-least-once 语义本身允许重复）：

```java
// 改进后：每 N 秒持久化一次，而不是每次递增都写
private static final ScheduledExecutorService PERSIST_SCHEDULER = ...;

static {
    PERSIST_SCHEDULER.scheduleWithFixedDelay(() -> {
        FileIOUtils.writeFileFromString(
            dbConfig.getSeekTimestampPath(), String.valueOf(seekTimestamp));
    }, 1, 1, TimeUnit.SECONDS);  // 每秒持久化一次
}

public static void nextSeekTimestamp() {
    seekTimestamp++;  // 只做内存递增，不写文件
}
```

**优化 2：锁分离**

将 seekTimestamp 的递增从 `Batcher.lock` 中剥离，使用独立的轻量级同步：

```java
// 改进后：seekTimestamp 使用 AtomicLong，不再需要 Batcher.lock
private static final AtomicLong seekTimestamp = new AtomicLong(-1);

public static void nextSeekTimestamp() {
    seekTimestamp.incrementAndGet();  // CAS 操作，无锁
}
```

原来需要加 `Batcher.lock` 的原因是保证 `checkAndPutToDefaultCF()` 中的直投判断和 seekTimestamp 递增不交错。锁分离后需要仔细处理直投判断的边界条件，确保不会丢消息。

#### 预期效果

- 去掉文件 IO：每秒少写几十次文件
- 锁分离后消费线程和扫描线程不再互相阻塞
- 整体 TPS 提升 **5%~10%**（这个优化的收益相对较小，但实现简单）

### 21.6 方案对比总结

| 方案 | 改动范围 | 实现难度 | TPS 提升 | 是否需要修改代码 |
|------|---------|---------|---------|----------------|
| 方案一：扫描发送解耦 | MqPushService | 中 | 3~4x | 是 |
| 方案二：扫描并行化 | PushWorker + MqPushService | 中 | Nx（N=并行度） | 是 |
| 方案三：增加发送线程 | chronos.yaml | 低 | 2~4x | 否（仅配置） |
| 方案四：多 Group 分片 | PProxy + 部署架构 | 高 | 线性扩展 | 是（PProxy 路由） |
| 方案五：seekTimestamp 优化 | MetaService | 低 | 5%~10% | 是 |

#### 推荐实施顺序

```
第一步：方案三（配置调优）→ 零成本，立即见效
    ↓
第二步：方案一（扫描发送解耦）→ 解决最大瓶颈（78%），收益最高
    ↓
第三步：方案五（seekTimestamp 优化）→ 改动小，消除锁竞争
    ↓
第四步：方案二（扫描并行化）→ 解决积压追赶场景
    ↓
第五步：方案四（多 Group 分片）→ 单机优化到极限后，水平扩展
```

# 设计演进日志

记录从需求到最终实现的完整讨论过程。

---

## 一、需求梳理

**场景**：服务收到 C 端创建订单后，在中台创建任务，任务结果通过两条通路返回：
- MQ 推送（快速通道）
- 5s 轮询（兜底）

**核心约束**：
- MQ 消息可能重复或丢失
- 任意处理实例可能漂移/断电，不能丢任务
- 两条通路收到结果后都要处理，不能重复处理
- 尽快获取任务结果

---

## 二、核心设计决策

### 决策1：两层防重
- **第一层（Redis 分布式锁）**：防止同一时刻多实例并发处理，`SETNX lockTTL=30s`
- **第二层（DB 状态机）**：`UPDATE WHERE status='pending'` 原子操作，持久化的幂等保障
- **原因**：锁只保护一个瞬间（TTL 内），DB 状态保护整个任务生命周期。两者互补，缺一不可。

### 决策2：轮询基于 Redis Sorted Set
- score = 下次轮询的 Unix 时间戳
- 多实例用 Lua 脚本原子弹出（`ZRANGEBYSCORE + ZREM`），每个任务只被一个实例取到
- 好处：无需选主，所有实例对等竞争，天然支持水平扩展，实例漂移不丢任务

### 决策3：MQ result 用 `*string` 而非 `string`
- 原设计用 `result == ""` 区分 MQ 推送和轮询调用
- 问题：若中台合法结果是空字符串，会误判为轮询，错误地再查一次中台
- 修复：改为 `mqResult *string`，`nil` = 轮询，非 nil（含 `&""`）= MQ

### 决策4：`TryClaimTask` 返回完整 Task
- 原设计：`(orderID string, claimed bool, err error)`
- 问题：`MarkDone` 成功后再 `GetTask` 取 orderID，若此时查询失败则通知永久丢失
- 修复：`TryClaimTask` 改为 `(*Task, error)`，`UPDATE` 成功后立即 `SELECT`（持有锁期间安全），一次性取回 `orderID` + `createdAt`，后续无需再查 DB

### 决策5：`pollCtx` 与 `GetTask`/`EnqueuePoll` 解耦
- 原设计：`GetTask` 和 `EnqueuePoll` 复用 10s 的 `pollCtx`
- 问题：`HandleResult` 接近耗尽 10s 后，后续操作全部超时，任务从轮询队列消失变孤儿
- 修复：`pollCtx` 只传给 `HandleResult`，`cancel()` 在其返回后立即调用，`GetTask`/`EnqueuePoll` 改用父 `ctx`

---

## 三、极端场景分析与处理

### 3.1 EnqueuePoll 失败 → 孤儿任务
**场景**：`ClaimDuePolls` ZREM 后，`EnqueuePoll` 失败，任务在 DB 是 `pending` 但不在 Redis 队列
**处理**：`Recovery Worker` 每分钟执行 `recoverOrphanPending`——扫 DB 中所有 pending 任务，Pipeline ZScore 批量检查是否在队列，不在则补入

### 3.2 实例崩溃 → processing 卡死
**场景**：实例在 `TryClaimTask` 成功后断电，任务永远是 `processing`
**处理**：`recoverStaleProcessing` 每分钟将 `updated_at < NOW-60s` 的 processing 任务重置为 pending
**最坏恢复时间**：锁TTL(30s) + Recovery间隔(60s) + Poller间隔(5s) ≈ 95s

### 3.3 HandleResult 超过 lockTTL(30s)
**场景**：处理耗时 > 30s，锁过期，Recovery 在 61s 时重置为 pending，新实例可再次 claim
**后果**：两个实例同时执行 `MarkDone`（同一结果，无数据损坏）和 `NotifyClient`（重复通知）
**对策**：监控 `task_handle_duration P99`，若超 30s 需告警并调大 `lockTTL`

### 3.4 Redis 全部丢失
**场景**：Redis 宕机重启且未持久化，轮询队列和所有锁消失
**处理**：Recovery 最多 1 分钟内通过扫 DB 重建轮询队列，不丢任务
**影响**：宕机到 Recovery 触发前，轮询完全停摆

### 3.5 NotifyClient 失败
**结论**：不需要持久化重试，C 端进入客户端时有主动拉取机制兜底

---

## 四、功能迭代

### 迭代1：任务超时终止（maxTaskAge = 5min）
- `maxPollRetries = 60`（次数）改为 `maxTaskAge = 5 * time.Minute`（时间语义）
- 两者解耦：调整轮询频率不再影响超时时长
- 超时判断位置：`processor.go` 的轮询路径，中台返回未完成时检查 `time.Since(createdAt) > maxTaskAge`
- 新增终态 `StatusExpired`

### 迭代2：用户取消任务
- 新增终态 `StatusCancelled`
- `CancelTask`：`UPDATE WHERE status='pending'`，只有 pending 可取消；同时 `DequeuePoll` 从队列移除
- processing 中的任务无法取消（返回 false，提示"处理中无法取消"）
- `poller.go` 重入队条件从 `!= StatusDone` 改为 `== StatusPending`，避免 cancelled/expired 被重新入队

---

## 五、监控指标设计

| 指标 | 类型 | 告警意义 |
|------|------|---------|
| `task_e2e_latency_seconds` | Histogram | P99 = 用户实际等待时长，最核心指标 |
| `task_processing_count` Gauge | Gauge | 长期非0 → 任务卡在 processing |
| `task_handle_duration P99 > 30s` | Histogram | 超过 lockTTL，有并发重复处理风险 |
| `task_skipped{reason=lock_busy}` 飙升 | Counter | 处理过慢或 MQ 重复消息严重 |
| `task_done{path=poll}` 占比高 | Counter | MQ 丢消息率高 |
| `task_recovery_stale_reset` 持续增长 | Counter | 实例频繁崩溃或处理超时 |
| `task_recovery_orphan_requeue` 持续增长 | Counter | Redis 频繁抖动 |
| `task_pending_count - poll_queue_size` 差值大 | Gauge | 大量孤儿任务 |

---

## 六、最终文件结构

```
task_demo/
├── go.mod / go.sum
├── DESIGN.md       系统设计图（Mermaid）
├── CHANGELOG.md    本文件，设计演进日志
└── task/
    ├── model.go     数据模型、状态常量、全局配置
    ├── repo.go      DB + Redis 操作
    ├── processor.go 幂等核心处理器（MQ/轮询共用入口）
    ├── consumer.go  MQ 快速通道
    ├── poller.go    分布式轮询兜底
    ├── service.go   对外接口、Recovery、Metrics Collector
    └── metrics.go   Prometheus 打点定义
```

---

## 七、关键常量

| 常量 | 值 | 含义 |
|------|----|------|
| `pollInterval` | 5s | 轮询间隔 |
| `lockTTL` | 30s | 分布式锁超时，需大于最坏处理时间 |
| `maxTaskAge` | 5min | 任务超时终止阈值 |
| Recovery 间隔 | 1min | stale processing 重置 + 孤儿补入 |
| Recovery processing 阈值 | 60s | `updated_at < NOW - 60s` 才重置 |
| Metrics 采集间隔 | 15s | Gauge 类指标采集频率 |
| Poller batchSize | 50 | 每轮最多领取任务数 |

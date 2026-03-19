# 任务结果处理模块 — 系统设计

---

## 1. 整体架构

```mermaid
graph TB
    subgraph External[外部]
        C[C端用户]
        MP[中台]
        MQ[消息队列]
    end

    subgraph Service[我的服务 多实例]
        API[API层]
        Consumer[MQ消费者]
        Poller[轮询器]
        Processor[幂等处理器]
        Recovery[Recovery Worker]
        Collector[Metrics Collector]
    end

    subgraph Storage[存储]
        DB[(MySQL)]
        Redis[(Redis)]
        Prom[(Prometheus)]
    end

    C -->|1 创建订单| API
    API -->|2 创建任务| MP
    API -->|3 写DB| DB
    API -->|3 入轮询队列| Redis
    MP -->|4a 任务结果| MQ
    MQ --> Consumer
    Consumer -->|fast path| Processor
    Poller -->|每5s 抢占到期任务| Redis
    Poller -->|4b 主动查询| MP
    Poller --> Processor
    Processor -->|分布式锁| Redis
    Processor -->|状态流转| DB
    Processor -->|5 通知结果| C
    Recovery -->|修复 processing| DB
    Recovery -->|补入孤儿任务| Redis
    Collector --> DB
    Collector --> Redis
    Collector --> Prom
    C -->|取消任务| API
    API -->|CancelTask| DB
```

---

## 2. 任务状态机

```mermaid
stateDiagram-v2
    direction LR

    [*]          --> pending    : CreateTask
    pending      --> processing : TryClaimTask 原子抢占
    processing   --> pending    : 中台未完成 ResetToPending
    processing   --> pending    : 实例崩溃 Recovery重置
    processing   --> done       : MarkDone
    processing   --> expired    : 超过5分钟
    pending      --> cancelled  : 用户取消

    done      --> [*]
    expired   --> [*]
    cancelled --> [*]
```

---

## 3. MQ 快速通道时序

```mermaid
sequenceDiagram
    actor C as C端
    participant Svc as 我的服务
    participant MP as 中台
    participant MQ as 消息队列
    participant Redis
    participant DB

    C->>Svc: 创建订单
    Svc->>MP: 创建任务
    Svc->>DB: INSERT status=pending
    Svc->>Redis: ZADD poll_queue score=now+5s
    Svc-->>C: 受理成功

    MP->>MQ: 任务完成 推送结果
    MQ->>Svc: Consume(taskID, result)

    Svc->>Redis: SETNX lock TTL=30s
    Redis-->>Svc: OK

    Svc->>DB: UPDATE status=processing WHERE status=pending
    DB-->>Svc: affected=1

    Svc->>DB: MarkDone
    Svc->>Redis: ZREM poll_queue
    Svc->>Redis: DEL lock
    Svc->>C: 通知结果
```

---

## 4. 轮询兜底时序

```mermaid
sequenceDiagram
    participant Redis
    participant Poller
    participant MP as 中台
    participant DB
    actor C as C端

    loop 每 5 秒
        Poller->>Redis: ZRANGEBYSCORE+ZREM Lua原子弹出
        Redis-->>Poller: taskID列表
        Poller->>Redis: SETNX lock
        Poller->>DB: UPDATE status=processing WHERE status=pending

        alt 中台已完成
            Poller->>MP: QueryResult
            MP-->>Poller: done=true
            Poller->>DB: MarkDone
            Poller->>Redis: ZREM poll_queue
            Poller->>C: 通知结果
        else 中台未完成
            Poller->>MP: QueryResult
            MP-->>Poller: done=false
            Poller->>DB: ResetToPending
            Poller->>Redis: ZADD score=now+5s
        else 超过5分钟
            Poller->>DB: MarkExpired
            Poller->>Redis: ZREM poll_queue
        end

        Poller->>Redis: DEL lock
    end
```

---

## 5. 两层防重机制

```mermaid
flowchart TD
    Start([HandleResult 被调用]) --> L1

    L1{"第一层: 分布式锁<br/>Redis SETNX"}
    L1 -->|抢锁失败| Skip1["TaskSkipped<br/>reason=lock_busy"]
    L1 -->|抢锁成功| L2

    L2{"第二层: DB 状态机<br/>UPDATE WHERE status=pending"}
    L2 -->|affected=0| Skip2["TaskSkipped<br/>reason=already_claimed"]
    L2 -->|affected=1| Process[继续处理]

    Process --> Done["MarkDone + 通知C端"]
    Done --> Release[DEL lock]

    Skip1 --> E([幂等退出])
    Skip2 --> E

    subgraph Scene1[第一层覆盖场景]
        S1[MQ重复消息同时到达]
        S2[轮询与MQ同时触发]
    end

    subgraph Scene2[第二层覆盖场景]
        S3[锁TTL到期后新实例抢锁]
        S4[MQ重复消息跨时间段到达]
    end

    style Skip1 fill:#f9c,stroke:#c36
    style Skip2 fill:#f9c,stroke:#c36
    style Done fill:#9fc,stroke:#3c6
```

---

## 6. Recovery Worker

```mermaid
flowchart TD
    Tick([每分钟触发]) --> P1 & P2

    subgraph P1[修复 stale processing]
        A1["UPDATE status=pending<br/>WHERE status=processing<br/>AND updated_at &lt; NOW-60s"]
        A1 --> A2{affected>0}
        A2 -->|是| A3[metric: recovery_stale_reset]
        A2 -->|否| A4[跳过]
    end

    subgraph P2[修复孤儿 pending]
        B1[SELECT id WHERE status=pending]
        B1 --> B2[Pipeline ZScore 批量检查]
        B2 --> B3{不在队列}
        B3 -->|是| B4["ZADD poll_queue 补入"]
        B4 --> B5[metric: recovery_orphan_requeue]
        B3 -->|否| B6[跳过]
    end
```

---

## 7. 实例漂移容灾时间线

```mermaid
flowchart LR
    A["t=0s<br/>实例A TryClaimTask成功<br/>status=processing<br/>持有锁 TTL=30s"]
    --> B["t=30s<br/>锁超时释放<br/>实例B抢锁成功<br/>但TryClaimTask返回nil<br/>status=processing非pending<br/>实例B幂等退出"]
    --> C["t=61s<br/>Recovery触发<br/>processing → pending<br/>同tick补入Redis队列"]
    --> D["t=66s<br/>新实例Poller领取<br/>正常处理完成"]

    style A fill:#ffc,stroke:#cc9
    style B fill:#fcc,stroke:#c66
    style C fill:#ccf,stroke:#66c
    style D fill:#cfc,stroke:#6c6
```

---

## 8. 监控指标

```mermaid
flowchart TB
    subgraph Alert[需要告警]
        A1[task_processing_error_total 任何step持续报错]
        A2[task_processing_count 长期非0]
        A3[task_handle_duration P99 超过30s]
        A4[task_skipped reason=lock_busy 飙升]
        A5[task_recovery_stale_reset 持续增长]
    end

    subgraph Insight[业务洞察]
        B1[task_e2e_latency P99 用户等待时长]
        B2[task_done path=poll占比 MQ丢消息率]
        B3[task_pending减poll_queue_size 孤儿数量]
        B4[task_poll_batch_size 打满则积压]
    end
```

---

## 9. 数据流总览

```mermaid
flowchart LR
    subgraph W[写入路径]
        W1[CreateTask] --> DB1[(DB)]
        W1 --> RD1[(Redis poll_queue)]
    end

    subgraph F[快速路径 fast path]
        MQ1[MQ消息] --> H1[HandleResult]
        H1 --> RD2[(Redis lock)]
        H1 --> DB2[(DB)]
        H1 --> RD3[(Redis poll_queue)]
    end

    subgraph P[兜底路径 fallback]
        RD4[(Redis poll_queue)] --> PL[Poller]
        PL --> H2[HandleResult]
        H2 --> MP2[中台]
    end

    subgraph R[修复路径]
        RC[Recovery] --> DB3[(DB)]
        RC --> RD5[(Redis poll_queue)]
    end
```

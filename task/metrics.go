package task

import "github.com/prometheus/client_golang/prometheus"

// Metrics 汇聚所有 Prometheus 打点指标。
// 通过 NewMetrics 创建后注入各组件，不使用全局变量，方便测试。
type Metrics struct {
	// ---- 任务生命周期 ----

	// task_created_total: 任务创建总数
	TaskCreatedTotal prometheus.Counter

	// task_done_total{path="mq|poll"}: 任务完成总数，区分 MQ 快速通道和轮询兜底
	// 关注：poll 占比高说明 MQ 丢消息严重
	TaskDoneTotal *prometheus.CounterVec

	// task_e2e_latency_seconds: 任务从创建到完成的端到端耗时
	// 关注：P99 直接反映用户等待时长
	TaskE2ELatencySeconds prometheus.Histogram

	// ---- 幂等防重 ----

	// task_skipped_total{reason="lock_busy|already_claimed"}
	//   lock_busy:       分布式锁被占用，说明有并发竞争（MQ 重复消息或多实例同时触发）
	//   already_claimed: DB 状态已非 pending，正常的幂等退出
	// 关注：lock_busy 持续飙升说明锁 TTL 内处理未完成，需检查慢查询或调大 lockTTL
	TaskSkippedTotal *prometheus.CounterVec

	// ---- HandleResult 处理耗时 ----

	// task_handle_duration_seconds{path="mq|poll"}: HandleResult 完整耗时
	// 关注：若 P99 > lockTTL(30s) 说明会触发锁过期并发问题
	HandleDurationSeconds *prometheus.HistogramVec

	// ---- 各步骤错误 ----

	// task_processing_error_total{step}: 按步骤统计错误
	//   acquire_lock    Redis 锁操作失败（Redis 不可用）
	//   claim_task      DB UPDATE/SELECT 失败
	//   query_platform  中台查询失败
	//   mark_done       结果落库失败
	//   notify_client   通知 C 端失败
	// 关注：任何 step 持续报错都需立即告警
	ProcessingErrorTotal *prometheus.CounterVec

	// ---- MQ 消费 ----

	// task_mq_consume_total{result="success|error|invalid"}
	//   invalid: 消息格式错误，直接丢弃
	//   error:   处理失败，触发 MQ 重投
	//   success: 正常消费
	// 关注：error 率高说明处理链路有问题；invalid 说明上游消息格式变更
	MQConsumeTotal *prometheus.CounterVec

	// ---- 轮询 ----

	// task_poll_batch_size: 每轮 tick 从 Redis 队列领取的任务数分布
	// 关注：持续为 0 说明 Redis 队列空（正常）或队列失效（异常）；持续打满 batchSize 说明积压
	PollBatchSize prometheus.Histogram

	// ---- Recovery ----

	// task_recovery_stale_reset_total: Recovery 将超时 processing 任务重置为 pending 的累计数
	// 关注：持续增长说明实例频繁崩溃或处理超时
	RecoveryStaleTotal prometheus.Counter

	// task_recovery_orphan_requeue_total: Recovery 补入孤儿 pending 任务的累计数
	// 关注：持续增长说明 EnqueuePoll 频繁失败（Redis 抖动）
	RecoveryOrphanTotal prometheus.Counter

	// ---- 实时状态（Gauge，周期性采集）----

	// task_poll_queue_size: Redis Sorted Set 当前大小
	// 关注：长期居高不下说明任务完成速度跟不上创建速度
	PollQueueSize prometheus.Gauge

	// task_pending_count: DB 中 pending 任务数
	// 关注：与 poll_queue_size 差值过大说明大量孤儿任务
	TaskPendingCount prometheus.Gauge

	// task_processing_count: DB 中 processing 任务数
	// 关注：正常应接近 0；长期非 0 说明有任务卡住，recovery 未及时触发
	TaskProcessingCount prometheus.Gauge
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		TaskCreatedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "task_created_total",
			Help: "Total number of tasks created.",
		}),
		TaskDoneTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "task_done_total",
			Help: "Total number of tasks completed, by processing path.",
		}, []string{"path"}),
		TaskE2ELatencySeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "task_e2e_latency_seconds",
			Help:    "End-to-end task latency from creation to completion.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300},
		}),
		TaskSkippedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "task_skipped_total",
			Help: "Tasks skipped by idempotency checks, by reason.",
		}, []string{"reason"}),
		HandleDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "task_handle_duration_seconds",
			Help:    "Duration of HandleResult, by processing path.",
			Buckets: prometheus.DefBuckets,
		}, []string{"path"}),
		ProcessingErrorTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "task_processing_error_total",
			Help: "Errors during task processing, by step.",
		}, []string{"step"}),
		MQConsumeTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "task_mq_consume_total",
			Help: "MQ messages consumed, by result.",
		}, []string{"result"}),
		PollBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "task_poll_batch_size",
			Help:    "Number of tasks claimed per poll cycle.",
			Buckets: []float64{0, 1, 5, 10, 20, 50},
		}),
		RecoveryStaleTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "task_recovery_stale_reset_total",
			Help: "Stale processing tasks reset to pending by recovery worker.",
		}),
		RecoveryOrphanTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "task_recovery_orphan_requeue_total",
			Help: "Orphan pending tasks re-enqueued by recovery worker.",
		}),
		PollQueueSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "task_poll_queue_size",
			Help: "Current number of tasks in the Redis poll queue.",
		}),
		TaskPendingCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "task_pending_count",
			Help: "Current number of pending tasks in DB.",
		}),
		TaskProcessingCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "task_processing_count",
			Help: "Current number of processing tasks in DB.",
		}),
	}

	reg.MustRegister(
		m.TaskCreatedTotal,
		m.TaskDoneTotal,
		m.TaskE2ELatencySeconds,
		m.TaskSkippedTotal,
		m.HandleDurationSeconds,
		m.ProcessingErrorTotal,
		m.MQConsumeTotal,
		m.PollBatchSize,
		m.RecoveryStaleTotal,
		m.RecoveryOrphanTotal,
		m.PollQueueSize,
		m.TaskPendingCount,
		m.TaskProcessingCount,
	)
	return m
}

package task

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// Notifier 通知 C 端的接口
type Notifier interface {
	NotifyClient(ctx context.Context, orderID, result string) error
}

// MiddlePlatform 中台查询接口
type MiddlePlatform interface {
	QueryResult(ctx context.Context, taskID string) (done bool, result string, err error)
}

type Processor struct {
	repo     *Repo
	notifier Notifier
	platform MiddlePlatform
	metrics  *Metrics
}

func NewProcessor(repo *Repo, notifier Notifier, platform MiddlePlatform, metrics *Metrics) *Processor {
	return &Processor{repo: repo, notifier: notifier, platform: platform, metrics: metrics}
}

// HandleResult 是 MQ 通道和轮询通道的统一处理入口，保证幂等。
//
//   - mqResult != nil：来自 MQ 推送，直接使用该值（空字符串也是合法结果）。
//   - mqResult == nil：来自轮询，需主动向中台查询。
func (p *Processor) HandleResult(ctx context.Context, taskID string, mqResult *string) error {
	path := "poll"
	if mqResult != nil {
		path = "mq"
	}

	// 记录 HandleResult 完整耗时；若 P99 > lockTTL(30s) 需告警
	start := time.Now()
	defer func() {
		p.metrics.HandleDurationSeconds.WithLabelValues(path).Observe(time.Since(start).Seconds())
	}()

	// Step 1: 分布式锁 —— 防止同一时刻多实例并发处理同一任务
	ok, err := p.repo.AcquireLock(ctx, taskID)
	if err != nil {
		p.metrics.ProcessingErrorTotal.WithLabelValues("acquire_lock").Inc()
		return fmt.Errorf("acquire lock: %w", err)
	}
	if !ok {
		// lock_busy 持续飙升说明有严重锁竞争，需检查慢处理或 MQ 重复消息率
		p.metrics.TaskSkippedTotal.WithLabelValues("lock_busy").Inc()
		slog.Info("task already being processed, skip", "taskID", taskID)
		return nil
	}
	defer p.repo.ReleaseLock(ctx, taskID)

	// Step 2: 状态机 —— 原子 pending→processing，同时取回 Task 数据（含 CreatedAt）
	t, err := p.repo.TryClaimTask(ctx, taskID)
	if err != nil {
		p.metrics.ProcessingErrorTotal.WithLabelValues("claim_task").Inc()
		return fmt.Errorf("claim task: %w", err)
	}
	if t == nil {
		// 状态已是 processing（锁过期后被抢）或 done（已处理完），幂等退出
		p.metrics.TaskSkippedTotal.WithLabelValues("already_claimed").Inc()
		slog.Info("task already claimed or done, skip", "taskID", taskID)
		return nil
	}

	// Step 3: 确定最终结果
	var result string
	if mqResult != nil {
		// 来自 MQ：直接使用，空字符串也是合法结果
		result = *mqResult
	} else {
		// 来自轮询：主动向中台查询
		done, r, qErr := p.platform.QueryResult(ctx, taskID)
		if qErr != nil {
			p.metrics.ProcessingErrorTotal.WithLabelValues("query_platform").Inc()
			_ = p.repo.ResetToPending(ctx, taskID)
			return fmt.Errorf("query platform: %w", qErr)
		}
		if !done {
			// 超过最大等待时长，标记为终态 expired，不再轮询
			if time.Since(t.CreatedAt) > maxTaskAge {
				_ = p.repo.MarkExpired(ctx, taskID)
				_ = p.repo.DequeuePoll(ctx, taskID)
				p.metrics.ProcessingErrorTotal.WithLabelValues("expired").Inc()
				slog.Warn("task expired", "taskID", taskID, "age", time.Since(t.CreatedAt))
				return nil
			}
			// 中台尚未完成，重置状态，等待下次轮询
			_ = p.repo.ResetToPending(ctx, taskID)
			return nil
		}
		result = r
	}

	// Step 4: 持久化结果
	if err := p.repo.MarkDone(ctx, taskID, result); err != nil {
		p.metrics.ProcessingErrorTotal.WithLabelValues("mark_done").Inc()
		_ = p.repo.ResetToPending(ctx, taskID)
		return fmt.Errorf("mark done: %w", err)
	}

	// 任务完成：记录通路计数 + 端到端耗时
	p.metrics.TaskDoneTotal.WithLabelValues(path).Inc()
	p.metrics.TaskE2ELatencySeconds.Observe(time.Since(t.CreatedAt).Seconds())

	// Step 5: 任务完成，从轮询队列摘除
	_ = p.repo.DequeuePoll(ctx, taskID)

	// Step 6: 通知 C 端（OrderID 已在 Step 2 取得，无需再查 DB）
	if nErr := p.notifier.NotifyClient(ctx, t.OrderID, result); nErr != nil {
		p.metrics.ProcessingErrorTotal.WithLabelValues("notify_client").Inc()
		slog.Error("notify client failed", "taskID", taskID, "orderID", t.OrderID, "err", nErr)
	}

	slog.Info("task done", "taskID", taskID, "orderID", t.OrderID)
	return nil
}

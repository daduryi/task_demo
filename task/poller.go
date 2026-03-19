package task

import (
	"context"
	"log/slog"
	"time"
)

// Poller 分布式轮询兜底
type Poller struct {
	repo      *Repo
	processor *Processor
	metrics   *Metrics
	batchSize int
}

func NewPoller(repo *Repo, processor *Processor, metrics *Metrics) *Poller {
	return &Poller{repo: repo, processor: processor, metrics: metrics, batchSize: 50}
}

func (p *Poller) Start(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.runOnce(ctx)
		}
	}
}

func (p *Poller) runOnce(ctx context.Context) {
	taskIDs, err := p.repo.ClaimDuePolls(ctx, p.batchSize)
	if err != nil {
		slog.Error("claim due polls failed", "err", err)
		return
	}

	// 每轮领取量：持续打满 batchSize 说明积压，持续为 0 且有大量 pending 说明队列异常
	p.metrics.PollBatchSize.Observe(float64(len(taskIDs)))

	if len(taskIDs) == 0 {
		return
	}

	slog.Info("polling tasks", "count", len(taskIDs))

	for _, taskID := range taskIDs {
		taskID := taskID
		go func() {
			// pollCtx 仅限制 HandleResult（中台查询等耗时操作）
			pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := p.processor.HandleResult(pollCtx, taskID, nil)
			cancel()
			if err != nil {
				slog.Error("poll handle failed, re-enqueue", "taskID", taskID, "err", err)
			}

			// GetTask / EnqueuePoll 使用父 ctx，与 HandleResult 的超时解耦
			t, getErr := p.repo.GetTask(ctx, taskID)
			if getErr != nil {
				slog.Error("get task failed after poll", "taskID", taskID, "err", getErr)
				return
			}
			if t.Status == StatusPending {
				if enqErr := p.repo.EnqueuePoll(ctx, taskID, time.Now().Add(pollInterval)); enqErr != nil {
					slog.Error("re-enqueue poll failed", "taskID", taskID, "err", enqErr)
				}
			}
		}()
	}
}

package task

import (
	"context"
	"log/slog"
	"time"
)

// Service 对外暴露的服务入口
type Service struct {
	repo     *Repo
	metrics  *Metrics
	poller   *Poller
	consumer *MQConsumer
}

func NewService(repo *Repo, notifier Notifier, platform MiddlePlatform, metrics *Metrics) *Service {
	processor := NewProcessor(repo, notifier, platform, metrics)
	return &Service{
		repo:     repo,
		metrics:  metrics,
		poller:   NewPoller(repo, processor, metrics),
		consumer: NewMQConsumer(processor, metrics),
	}
}

// CreateTask 在中台成功创建任务后调用，登记任务并加入轮询队列。
func (s *Service) CreateTask(ctx context.Context, taskID, orderID string) error {
	_, err := s.repo.db.ExecContext(ctx,
		`INSERT INTO tasks (id, order_id, status, created_at, updated_at)
         VALUES (?, ?, 'pending', NOW(), NOW())`,
		taskID, orderID,
	)
	if err != nil {
		return err
	}
	s.metrics.TaskCreatedTotal.Inc()
	return s.repo.EnqueuePoll(ctx, taskID, time.Now().Add(pollInterval))
}

// CancelTask 取消任务，由 C 端用户触发。
// 仅 pending 状态可取消，返回 false 表示任务已在处理中或已终态。
func (s *Service) CancelTask(ctx context.Context, taskID string) (bool, error) {
	return s.repo.CancelTask(ctx, taskID)
}

// Consumer 返回 MQ 消费者，供 MQ 框架注册回调使用
func (s *Service) Consumer() *MQConsumer {
	return s.consumer
}

// StartPoller 启动分布式轮询兜底
func (s *Service) StartPoller(ctx context.Context) {
	go s.poller.Start(ctx)
}

// StartRecovery 启动恢复 worker，每分钟执行两项修复：
//  1. 将崩溃实例遗留的超时 processing 任务重置为 pending。
//  2. 将 pending 但不在 Redis 轮询队列的"孤儿任务"补入队列。
func (s *Service) StartRecovery(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.recoverStaleProcessing(ctx)
				s.recoverOrphanPending(ctx)
			}
		}
	}()
}

// StartMetricsCollector 周期性采集实时状态 Gauge（Redis 队列大小、DB 任务分布）
func (s *Service) StartMetricsCollector(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.collectGauges(ctx)
			}
		}
	}()
}

func (s *Service) collectGauges(ctx context.Context) {
	// Redis 轮询队列大小
	if size, err := s.repo.rdb.ZCard(ctx, pollQueueKey).Result(); err == nil {
		s.metrics.PollQueueSize.Set(float64(size))
	}

	// DB 各状态任务数
	var pending, processing int64
	_ = s.repo.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM tasks WHERE status='pending'`,
	).Scan(&pending)
	_ = s.repo.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM tasks WHERE status='processing'`,
	).Scan(&processing)
	s.metrics.TaskPendingCount.Set(float64(pending))
	s.metrics.TaskProcessingCount.Set(float64(processing))
}

func (s *Service) recoverStaleProcessing(ctx context.Context) {
	res, err := s.repo.db.ExecContext(ctx,
		`UPDATE tasks SET status='pending', updated_at=NOW()
         WHERE status='processing'
           AND updated_at < NOW() - INTERVAL 60 SECOND`,
	)
	if err != nil {
		slog.Error("recovery: reset processing failed", "err", err)
		return
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.metrics.RecoveryStaleTotal.Add(float64(n))
		slog.Info("recovery: reset stale processing tasks", "count", n)
	}
}

func (s *Service) recoverOrphanPending(ctx context.Context) {
	orphans, err := s.repo.GetOrphanPendingTasks(ctx, 200)
	if err != nil {
		slog.Error("recovery: get orphan tasks failed", "err", err)
		return
	}
	var count int
	for _, taskID := range orphans {
		if err := s.repo.EnqueuePoll(ctx, taskID, time.Now().Add(pollInterval)); err != nil {
			slog.Error("recovery: re-enqueue orphan failed", "taskID", taskID, "err", err)
			continue
		}
		count++
	}
	if count > 0 {
		s.metrics.RecoveryOrphanTotal.Add(float64(count))
		slog.Info("recovery: re-enqueued orphan pending tasks", "count", count)
	}
}

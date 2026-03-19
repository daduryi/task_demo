package task

import (
	"context"
	"database/sql"
	"time"

	"github.com/redis/go-redis/v9"
)

type Repo struct {
	db  *sql.DB
	rdb *redis.Client
}

func NewRepo(db *sql.DB, rdb *redis.Client) *Repo {
	return &Repo{db: db, rdb: rdb}
}

// TryClaimTask 原子地将任务状态从 pending → processing。
// 抢到处理权时返回完整 Task（含 OrderID、CreatedAt），供上层计算端到端耗时，避免后续再查 DB。
// 未抢到（状态非 pending）时返回 nil, nil。
// 调用方持有分布式锁，UPDATE 与 SELECT 之间不存在并发修改。
func (r *Repo) TryClaimTask(ctx context.Context, taskID string) (*Task, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE tasks SET status='processing', updated_at=NOW()
         WHERE id=? AND status='pending'`,
		taskID,
	)
	if err != nil {
		return nil, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return nil, nil // 未抢到
	}
	// 持有分布式锁期间查询，安全
	t := &Task{}
	err = r.db.QueryRowContext(ctx,
		`SELECT id, order_id, status, COALESCE(result,''), created_at FROM tasks WHERE id=?`,
		taskID,
	).Scan(&t.ID, &t.OrderID, &t.Status, &t.Result, &t.CreatedAt)
	if err != nil {
		// 查询失败，回滚状态，不留 processing 孤儿
		_, _ = r.db.ExecContext(ctx,
			`UPDATE tasks SET status='pending' WHERE id=? AND status='processing'`, taskID,
		)
		return nil, err
	}
	return t, nil
}

// ResetToPending 将卡住的 processing 任务重置回 pending
func (r *Repo) ResetToPending(ctx context.Context, taskID string) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE tasks SET status='pending', updated_at=NOW()
         WHERE id=? AND status='processing'`,
		taskID,
	)
	return err
}

// CancelTask 将任务从 pending 状态取消。
// 只有 pending 状态可以取消；processing/done/expired 状态返回 false。
// 取消成功后同时从轮询队列移除，避免轮询继续触发。
func (r *Repo) CancelTask(ctx context.Context, taskID string) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE tasks SET status='cancelled', updated_at=NOW()
         WHERE id=? AND status='pending'`,
		taskID,
	)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	_ = r.DequeuePoll(ctx, taskID)
	return true, nil
}

func (r *Repo) MarkExpired(ctx context.Context, taskID string) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE tasks SET status='expired', updated_at=NOW() WHERE id=?`, taskID,
	)
	return err
}

func (r *Repo) MarkDone(ctx context.Context, taskID, result string) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE tasks SET status='done', result=?, updated_at=NOW() WHERE id=?`,
		result, taskID,
	)
	return err
}

func (r *Repo) GetTask(ctx context.Context, taskID string) (*Task, error) {
	t := &Task{}
	err := r.db.QueryRowContext(ctx,
		`SELECT id, order_id, status, COALESCE(result,'') FROM tasks WHERE id=?`,
		taskID,
	).Scan(&t.ID, &t.OrderID, &t.Status, &t.Result)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// EnqueuePoll 将任务加入轮询队列，score = 下次轮询时间戳（毫秒）
func (r *Repo) EnqueuePoll(ctx context.Context, taskID string, nextAt time.Time) error {
	return r.rdb.ZAdd(ctx, pollQueueKey, redis.Z{
		Score:  float64(nextAt.UnixMilli()),
		Member: taskID,
	}).Err()
}

// DequeuePoll 从轮询队列移除（任务完成后调用）
func (r *Repo) DequeuePoll(ctx context.Context, taskID string) error {
	return r.rdb.ZRem(ctx, pollQueueKey, taskID).Err()
}

// claimPollScript 原子地从 Sorted Set 弹出到期任务。
// 多实例并发调用时，每个 taskID 只会被一个实例取到。
var claimPollScript = redis.NewScript(`
local now   = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit)
if #items == 0 then return {} end
redis.call('ZREM', KEYS[1], unpack(items))
return items
`)

// ClaimDuePolls 抢占当前到期的轮询任务，返回 taskID 列表
func (r *Repo) ClaimDuePolls(ctx context.Context, limit int) ([]string, error) {
	res, err := claimPollScript.Run(ctx, r.rdb, []string{pollQueueKey},
		time.Now().UnixMilli(), limit,
	).StringSlice()
	if err == redis.Nil {
		return nil, nil
	}
	return res, err
}

// GetOrphanPendingTasks 返回 DB 中 pending 但不在 Redis 轮询队列的任务 ID。
// 用于 Recovery：EnqueuePoll 失败后的任务会落入此类，需补入队列。
func (r *Repo) GetOrphanPendingTasks(ctx context.Context, limit int) ([]string, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT id FROM tasks WHERE status='pending' LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil
	}

	// 批量检查哪些 id 不在 Redis Sorted Set 中
	pipe := r.rdb.Pipeline()
	cmds := make([]*redis.FloatCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.ZScore(ctx, pollQueueKey, id)
	}
	_, _ = pipe.Exec(ctx)

	var orphans []string
	for i, cmd := range cmds {
		if cmd.Err() == redis.Nil {
			// ZScore 返回 Nil 说明该 id 不在队列中
			orphans = append(orphans, ids[i])
		}
	}
	return orphans, nil
}

// AcquireLock 获取分布式锁，防止同一任务被多实例并发处理
func (r *Repo) AcquireLock(ctx context.Context, taskID string) (bool, error) {
	return r.rdb.SetNX(ctx, lockKeyPrefix+taskID, "1", lockTTL).Result()
}

// ReleaseLock 释放分布式锁
func (r *Repo) ReleaseLock(ctx context.Context, taskID string) {
	r.rdb.Del(ctx, lockKeyPrefix+taskID)
}
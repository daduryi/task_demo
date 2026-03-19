package task

import "time"

type Status string

const (
	StatusPending    Status = "pending"    // 等待结果
	StatusProcessing Status = "processing" // 处理中（防并发）
	StatusDone       Status = "done"       // 已完成（终态）
	StatusExpired    Status = "expired"    // 超时终止（终态）
	StatusCancelled  Status = "cancelled"  // 用户取消（终态）
)

type Task struct {
	ID        string
	OrderID   string
	Status    Status
	Result    string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Redis Sorted Set key，score = 下次轮询的 Unix 毫秒时间戳
const pollQueueKey = "task:poll_queue"

// 分布式锁 key 前缀
const lockKeyPrefix = "task:lock:"

const (
	pollInterval = 5 * time.Second
	lockTTL      = 30 * time.Second  // 处理超时上限，防止锁死
	maxTaskAge   = 5 * time.Minute   // 任务超过此时长仍未完成，标记为 expired
)
package task

import (
	"context"
	"encoding/json"
	"log/slog"
)

// MQMessage MQ 消息结构
type MQMessage struct {
	TaskID string `json:"task_id"`
	Result string `json:"result"`
}

// MQConsumer MQ 消费者（快速通道）
type MQConsumer struct {
	processor *Processor
	metrics   *Metrics
}

func NewMQConsumer(processor *Processor, metrics *Metrics) *MQConsumer {
	return &MQConsumer{processor: processor, metrics: metrics}
}

// Consume 处理单条 MQ 消息。
// 返回 nil  → ack。
// 返回 error → MQ 重投，结合幂等设计可安全重试。
func (c *MQConsumer) Consume(ctx context.Context, body []byte) error {
	var msg MQMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		// 格式错误直接 ack，避免死信循环
		c.metrics.MQConsumeTotal.WithLabelValues("invalid").Inc()
		slog.Error("invalid mq message", "err", err, "body", string(body))
		return nil
	}

	slog.Info("mq message received", "taskID", msg.TaskID)

	if err := c.processor.HandleResult(ctx, msg.TaskID, &msg.Result); err != nil {
		c.metrics.MQConsumeTotal.WithLabelValues("error").Inc()
		slog.Error("handle mq result failed", "taskID", msg.TaskID, "err", err)
		return err // 触发 MQ 重投
	}

	c.metrics.MQConsumeTotal.WithLabelValues("success").Inc()
	return nil
}

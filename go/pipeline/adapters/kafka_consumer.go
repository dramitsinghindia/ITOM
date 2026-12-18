// Package adapters provides Kafka consumer workers with retries and DLQ routing.

package adapters

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"itom/go/pipeline"
)

const TopicDLQ = "events.dlq"

// DLQEnvelope wraps a failed Kafka message with failure metadata.
type DLQEnvelope struct {
	Topic     string    `json:"topic"`
	Key       string    `json:"key"`
	Error     string    `json:"error"`
	Payload   string    `json:"payload"`
	FailedAt  time.Time `json:"failed_at"`
}

// KafkaWorker runs a Kafka consumer group loop with exponential backoff retries
// and Dead-Letter Queue (DLQ) fallback on unrecoverable errors.
type KafkaWorker struct {
	Reader     *kafka.Reader
	DLQ        pipeline.Producer
	MaxRetries int
	Handler    func(ctx context.Context, key string, value []byte) error
}

func NewKafkaReader(brokers []string, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	})
}

func (w *KafkaWorker) Run(ctx context.Context) error {
	retries := w.MaxRetries
	if retries <= 0 {
		retries = 3
	}
	for {
		msg, err := w.Reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Error("kafka fetch error", "topic", w.Reader.Config().Topic, "err", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var handleErr error
		backoff := 100 * time.Millisecond
		for attempt := 0; attempt < retries; attempt++ {
			handleErr = w.Handler(ctx, string(msg.Key), msg.Value)
			if handleErr == nil {
				break
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
				backoff *= 2
			}
		}

		if handleErr != nil && w.DLQ != nil {
			dlqPayload, _ := json.Marshal(DLQEnvelope{
				Topic:    msg.Topic,
				Key:      string(msg.Key),
				Error:    handleErr.Error(),
				Payload:  string(msg.Value),
				FailedAt: time.Now().UTC(),
			})
			_ = w.DLQ.Produce(ctx, TopicDLQ, string(msg.Key), dlqPayload)
			slog.Warn("message routed to DLQ", "topic", msg.Topic, "key", string(msg.Key), "err", handleErr)
		}

		if err := w.Reader.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			slog.Error("kafka commit error", "topic", msg.Topic, "err", err)
		}
	}
}

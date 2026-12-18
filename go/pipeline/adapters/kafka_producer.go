// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.

package adapters

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
	"itom/go/pipeline"
)

// KafkaProducer is a pipeline.Producer backed by Kafka.
//
// Messages are produced to the requested topic (or defaultTopic when empty)
// and keyed by tenant|fingerprint so that all alerts for the same fingerprint
// land on one partition in order.
type KafkaProducer struct {
	writer       *kafka.Writer
	defaultTopic string
}

func NewKafkaProducer(brokers []string, defaultTopic string) *KafkaProducer {
	return &KafkaProducer{
		defaultTopic: defaultTopic,
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Balancer:               &kafka.Hash{},
			BatchTimeout:           10 * time.Millisecond,
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
		},
	}
}

func (k *KafkaProducer) Produce(ctx context.Context, topic, key string, value []byte) error {
	t := topic
	if t == "" {
		t = k.defaultTopic
	}
	msg := kafka.Message{
		Topic: t,
		Key:   []byte(key),
		Value: value,
	}
	return k.writer.WriteMessages(ctx, msg)
}

func (k *KafkaProducer) Close() error {
	return k.writer.Close()
}

// compile-time interface check
var _ pipeline.Producer = (*KafkaProducer)(nil)

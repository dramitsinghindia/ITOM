// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.

package adapters

import (
	"context"

	"github.com/segmentio/kafka-go"
	"itom/go/pipeline"
)

// KafkaProducer is a pipeline.Producer backed by Kafka.
//
// Messages are produced to the configured topic and keyed by tenant|fingerprint
// so that all alerts for the same fingerprint land on one partition in order.
type KafkaProducer struct {
	writer *kafka.Writer
}

func NewKafkaProducer(brokers []string, topic string) *KafkaProducer {
	return &KafkaProducer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			BatchTimeout: 10 * time.Millisecond,
		},
	}
}

func (k *KafkaProducer) Produce(ctx context.Context, topic, key string, value []byte) error {
	// Override topic if provided at produce time; otherwise use configured topic.
	t := topic
	if t == "" {
		t = k.writer.Topic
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

package analyzer

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaSource reads events from a Kafka topic as part of a consumer group.
type KafkaSource struct {
	topic string
	r     *kafka.Reader
}

var _ Source = (*KafkaSource)(nil)

// NewKafkaSource creates a reader. A new group starts at the latest offset: windows
// use processing time, so replaying history would make rates meaningless.
func NewKafkaSource(brokers []string, topic, group string) *KafkaSource {
	return &KafkaSource{
		topic: topic,
		r: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			Topic:       topic,
			GroupID:     group,
			MinBytes:    1,
			MaxBytes:    1 << 20,
			MaxWait:     500 * time.Millisecond,
			StartOffset: kafka.LastOffset,
		}),
	}
}

// Fetch returns the next message without committing it.
func (s *KafkaSource) Fetch(ctx context.Context) (Msg, error) {
	m, err := s.r.FetchMessage(ctx)
	if err != nil {
		return Msg{}, err
	}
	return Msg{Topic: m.Topic, Partition: m.Partition, Offset: m.Offset, Value: m.Value}, nil
}

// Commit marks the given messages, and everything before them in their partitions, as processed.
func (s *KafkaSource) Commit(ctx context.Context, msgs ...Msg) error {
	km := make([]kafka.Message, len(msgs))
	for i, m := range msgs {
		topic := m.Topic
		if topic == "" {
			topic = s.topic
		}
		km[i] = kafka.Message{Topic: topic, Partition: m.Partition, Offset: m.Offset}
	}
	return s.r.CommitMessages(ctx, km...)
}

// Close leaves the consumer group and releases connections.
func (s *KafkaSource) Close() error { return s.r.Close() }

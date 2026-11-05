package events

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaSink writes batches of events to a Kafka topic.
type KafkaSink struct {
	w *kafka.Writer
}

var _ Sink = (*KafkaSink)(nil)

// NewKafkaSink creates a sink for the given brokers and topic.
func NewKafkaSink(brokers []string, topic string) *KafkaSink {
	return &KafkaSink{w: &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{}, // same key, same partition, so one route stays in order
		RequiredAcks: kafka.RequireOne,
		// Our publisher already batches. A short timeout stops the writer from waiting
		// its default second to flush a batch that is smaller than its own batch size.
		BatchTimeout: 10 * time.Millisecond,
	}}
}

// Write encodes the batch and sends it. It respects ctx.
func (s *KafkaSink) Write(ctx context.Context, batch []Event) error {
	msgs := make([]kafka.Message, 0, len(batch))
	for _, e := range batch {
		m, err := toMessage(e)
		if err != nil {
			return fmt.Errorf("encode event: %w", err)
		}
		msgs = append(msgs, m)
	}
	return s.w.WriteMessages(ctx, msgs...)
}

// Close releases the writer's connections.
func (s *KafkaSink) Close() error { return s.w.Close() }

// wireEvent is the JSON shape stored in Kafka. The analyzer (M6) reads this.
type wireEvent struct {
	Timestamp time.Time `json:"timestamp"`
	Route     string    `json:"route"`
	Method    string    `json:"method"`
	Status    int       `json:"status"`
	LatencyMs float64   `json:"latency_ms"`
}

// toMessage encodes an event. The key is the route name, so every event of one
// route goes to the same partition.
func toMessage(e Event) (kafka.Message, error) {
	b, err := json.Marshal(wireEvent{
		Timestamp: e.Timestamp,
		Route:     e.Route,
		Method:    e.Method,
		Status:    e.Status,
		LatencyMs: float64(e.Latency) / float64(time.Millisecond),
	})
	if err != nil {
		return kafka.Message{}, err
	}
	return kafka.Message{Key: []byte(e.Route), Value: b}, nil
}

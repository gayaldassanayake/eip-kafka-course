package shared

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// CollectN reads up to n messages from `topic` and returns them. Used by
// integration tests to assert that the section's pipeline produced what we
// expected. Returns whatever it collected before the context deadline — the
// caller asserts on the slice length.
func CollectN(ctx context.Context, t *testing.T, broker, topic, group string, n int) []kafka.Message {
	t.Helper()
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: group,
		// Start at the latest message so tests can publish then read deterministically.
		StartOffset: kafka.LastOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	out := make([]kafka.Message, 0, n)
	for len(out) < n {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return out
		}
		out = append(out, m)
	}
	return out
}

// PublishOne is a one-shot producer for tests. Don't use this in production
// code — make a real *kafka.Writer and reuse it.
func PublishOne(ctx context.Context, broker, topic string, key, value []byte) error {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(broker),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		AllowAutoTopicCreation: false,
		RequiredAcks:           kafka.RequireAll,
	}
	defer w.Close()
	return w.WriteMessages(ctx, kafka.Message{Key: key, Value: value, Time: time.Now()})
}

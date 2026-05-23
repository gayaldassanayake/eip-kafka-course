package orders

import (
	"context"
	"errors"
	"log"

	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

// NewReader returns a consumer-group reader. Two consumers built with the same
// group share the load (P2P); consumers in different groups each see every
// message (Pub-Sub).
func NewReader(group, topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{shared.Broker()},
		Topic:       topic,
		GroupID:     group,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
}

// RunConsumer reads orders and calls handle for each one. Stops on ctx.Done.
func RunConsumer(ctx context.Context, r *kafka.Reader, label string, handle func(Order)) error {
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return err
		}
		o, err := Unmarshal(m.Value)
		if err != nil {
			log.Printf("[%s] skip malformed: %v", label, err)
			continue
		}
		handle(o)
	}
}

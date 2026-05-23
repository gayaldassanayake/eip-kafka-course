package main

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section01/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

const (
	topic = "order-placed"
	group = "analytics"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := NewReader(shared.Broker())
	defer r.Close()

	log.Printf("consumer group=%s topic=%s — waiting for messages...", group, topic)
	if err := Run(ctx, r); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("consumer: %v", err)
	}
}

// NewReader returns a consumer-group Reader. The group ID is what causes
// Kafka to track committed offsets for us and split partitions across
// instances of this binary.
func NewReader(broker string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     group,
		StartOffset: kafka.FirstOffset, // process history on first run; ignored once group has commits
		MinBytes:    1,
		MaxBytes:    10e6,
	})
}

// Run reads until ctx is done or the reader is closed.
func Run(ctx context.Context, r *kafka.Reader) error {
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		o, err := orders.Unmarshal(m.Value)
		if err != nil {
			log.Printf("skip malformed message at p=%d off=%d: %v", m.Partition, m.Offset, err)
			continue
		}
		log.Printf("partition=%d offset=%d %s seq=%d %s $%.2f",
			m.Partition, m.Offset, o.OrderID, o.Seq, o.Event, o.Amount)
	}
}

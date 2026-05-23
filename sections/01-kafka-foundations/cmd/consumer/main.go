package main

import (
	"context"
	"errors"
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

// NewReader returns a consumer-group Reader for `topic` with GroupID = `group`.
//
// TODO:
//   - Brokers: []string{broker}
//   - Topic = topic, GroupID = group
//   - StartOffset = kafka.FirstOffset so historical messages get replayed on first run
//   - sensible MinBytes/MaxBytes (1 / 10e6 works fine)
//
// Hint: do NOT set Partition when using GroupID; kafka-go panics.
func NewReader(broker string) *kafka.Reader {
	panic("TODO: build *kafka.Reader using kafka.NewReader and the config above")
}

// Run reads messages until ctx is done. For each message: Unmarshal to an Order
// and log it.
//
// TODO: loop on r.ReadMessage(ctx). Decode each message with orders.Unmarshal
// and log fields including m.Partition + m.Offset to make per-partition
// ordering visible.
func Run(ctx context.Context, r *kafka.Reader) error {
	panic("TODO: implement the read loop")
}

// Keep this here — kept around so future revisions can attach Order metadata.
var _ = orders.Order{}

package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/eip-kafka-course/section07/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: orders.TopicConfirms,
		GroupID: "aggregator", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicReady, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	var mu sync.Mutex
	state := map[string]int{} // orderId -> confirmed so far

	log.Println("[aggregator] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		c, err := orders.Unmarshal[orders.PickConfirmed](m.Value)
		if err != nil {
			continue
		}
		if err := handleConfirm(ctx, w, &mu, state, c); err != nil {
			log.Printf("handle %s: %v", c.OrderID, err)
		}
	}
}

// handleConfirm updates the per-order count and emits OrderReady once all
// expected picks have arrived.
//
// TODO:
//   1. Increment state[c.OrderID] under the mutex.
//   2. If state[c.OrderID] == c.Total: the order is complete — delete state[c.OrderID]
//      and publish an orders.OrderReady to orders.TopicReady keyed by c.OrderID.
//
// Production aggregators also handle:
//   - Timeouts (some confirmations never arrive) — drop after a wall-clock deadline
//   - Restarts — durable state instead of an in-memory map (Postgres / Kafka Streams state store)
func handleConfirm(ctx context.Context, w *kafka.Writer, mu *sync.Mutex, state map[string]int, c orders.PickConfirmed) error {
	panic("TODO: update state under the mutex, emit OrderReady when state == c.Total")
}

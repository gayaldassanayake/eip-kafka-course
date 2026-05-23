package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eip-kafka-course/section10/internal/payments"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: payments.DLQTopic,
		GroupID: "dlq-retry", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: payments.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	log.Println("[dlq-retry] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		e, err := payments.Unmarshal(m.Value)
		if err != nil {
			continue
		}
		// Exponential backoff capped at 5s, just to slow the loop.
		d := time.Duration(1<<min(e.Retry, 3)) * 200 * time.Millisecond
		time.Sleep(d)
		// We re-deliver with the original EventID so the idempotency layer protects us.
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)}); err != nil {
			log.Printf("republish %s: %v", e.EventID, err)
			continue
		}
		log.Printf("redelivered %s after %v", e.EventID, d)
	}
}

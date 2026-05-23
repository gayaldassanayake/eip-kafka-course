package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section06/internal/filter"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: filter.TopicIn,
		GroupID: "filter", StartOffset: kafka.FirstOffset,
		MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: filter.TopicOut, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	log.Println("[filter] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		o, err := filter.Unmarshal(m.Value)
		if err != nil {
			log.Printf("malformed p=%d off=%d: %v", m.Partition, m.Offset, err)
			continue
		}
		if !filter.KeepOrder(o) {
			log.Printf("drop %s (email=%s amount=%.2f)", o.OrderID, o.Email, o.Amount)
			continue
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: m.Value}); err != nil {
			log.Printf("publish: %v", err)
		}
	}
}

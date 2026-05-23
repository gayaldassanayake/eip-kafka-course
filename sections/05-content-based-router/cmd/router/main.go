package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section05/internal/routing"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{shared.Broker()},
		Topic:       routing.TopicIn,
		GroupID:     "router",
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()

	// One writer per destination topic. kafka-go uses Topic on the message
	// when the writer's Topic is empty.
	out := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()),
		// leave Topic empty; set on each message
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	defer out.Close()

	log.Println("[router] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		o, err := routing.Unmarshal(m.Value)
		if err != nil {
			log.Printf("malformed p=%d off=%d: %v", m.Partition, m.Offset, err)
			continue
		}
		dest, err := routing.Route(o)
		if err != nil {
			log.Printf("route skip: %v", err)
			continue
		}
		if err := out.WriteMessages(ctx, kafka.Message{Topic: dest, Key: m.Key, Value: m.Value}); err != nil {
			log.Printf("publish %s: %v", dest, err)
			continue
		}
		log.Printf("%s -> %s", o.OrderID, dest)
	}
}

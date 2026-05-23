package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section03/internal/work"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	n := flag.Int("n", 600, "number of pick tasks to publish")
	flag.Parse()

	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: work.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchSize: 100,
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	batch := make([]kafka.Message, 0, *n)
	for i := 0; i < *n; i++ {
		t := work.Task{
			TaskID:   fmt.Sprintf("T-%06d", i),
			OrderID:  fmt.Sprintf("ORD-%04d", i/3),
			ItemSKU:  fmt.Sprintf("SKU-%d", i%20),
			Quantity: 1,
		}
		body, _ := t.Marshal()
		batch = append(batch, kafka.Message{Key: t.Key(), Value: body})
	}
	if err := w.WriteMessages(ctx, batch...); err != nil {
		log.Fatalf("publish: %v", err)
	}
	log.Printf("published %d tasks", *n)
}

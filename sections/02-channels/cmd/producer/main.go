package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section02/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

const topic = "order-placed"

func main() {
	n := flag.Int("n", 30, "number of orders to publish")
	flag.Parse()

	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for i := 0; i < *n; i++ {
		o := orders.Order{
			OrderID: fmt.Sprintf("ORD-%04d", i),
			UserID:  fmt.Sprintf("U-%d", i%7),
			Email:   fmt.Sprintf("u%d@example.com", i%7),
			Amount:  10 + float64(i),
		}
		body, _ := o.Marshal()
		if err := w.WriteMessages(ctx, kafka.Message{Key: o.Key(), Value: body}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Printf("published %d orders", *n)
}

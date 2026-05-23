package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section15/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicIn,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Half v1 (no currency), half v2.
	for i := 0; i < 10; i++ {
		o := orders.Order{OrderID: fmt.Sprintf("ORD-%04d", i), UserID: "U-1", Amount: 10 + float64(i)}
		if i%2 == 1 {
			o.Currency = "USD"
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.Marshal(o)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Println("published 10 orders (mix of v1 + v2)")
}

package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section07/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicOrders,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	lineCounts := []int{2, 3, 1, 4, 2}
	for i, n := range lineCounts {
		o := orders.Order{OrderID: fmt.Sprintf("ORD-%03d", i)}
		for j := 0; j < n; j++ {
			o.Lines = append(o.Lines, orders.LineItem{SKU: fmt.Sprintf("SKU-%d", j), Quantity: 1})
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.MustMarshal(o)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
		log.Printf("published %s with %d lines", o.OrderID, n)
	}
}

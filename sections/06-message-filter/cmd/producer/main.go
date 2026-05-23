package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section06/internal/filter"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: filter.TopicIn,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	orders := []filter.Order{}
	for i := 0; i < 12; i++ {
		orders = append(orders, filter.Order{OrderID: fmt.Sprintf("L-%d", i), Email: fmt.Sprintf("u%d@example.com", i), Amount: 10 + float64(i)})
	}
	for i := 0; i < 5; i++ {
		orders = append(orders, filter.Order{OrderID: fmt.Sprintf("T-%d", i), Email: fmt.Sprintf("qa%d@test.example", i), Amount: 50})
	}
	for i := 0; i < 3; i++ {
		orders = append(orders, filter.Order{OrderID: fmt.Sprintf("S-%d", i), Email: fmt.Sprintf("u%d@example.com", i), Amount: 0.50})
	}
	for _, o := range orders {
		body, _ := o.Marshal()
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: body}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Printf("published %d orders (12 legit, 5 test, 3 sub-$1)", len(orders))
}

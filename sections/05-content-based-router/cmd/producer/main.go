package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section05/internal/routing"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	n := flag.Int("n", 30, "number of orders to publish")
	flag.Parse()
	regions := []string{"US", "EU", "APAC"}

	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: routing.TopicIn,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < *n; i++ {
		o := routing.Order{
			OrderID: fmt.Sprintf("ORD-%04d", i),
			Region:  regions[i%3],
			Amount:  10 + float64(i),
		}
		body, _ := o.Marshal()
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: body}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Printf("published %d orders", *n)
}

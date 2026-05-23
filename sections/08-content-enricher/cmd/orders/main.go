package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section08/internal/enrich"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: enrich.TopicThin,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 10; i++ {
		o := enrich.ThinOrder{
			OrderID: fmt.Sprintf("ORD-%03d", i),
			UserID:  fmt.Sprintf("U-%03d", i),
			Amount:  10 + float64(i),
		}
		b, _ := json.Marshal(o)
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: b}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Println("published 10 thin orders")
}

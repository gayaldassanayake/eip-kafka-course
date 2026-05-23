package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section10/internal/payments"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: payments.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 20; i++ {
		e := payments.Event{
			EventID: fmt.Sprintf("EVT-%05d", i),
			OrderID: fmt.Sprintf("ORD-%04d", i),
			UserID:  fmt.Sprintf("U-%d", i%5),
			Amount:  10 + float64(i),
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Println("published 20 payments")
}

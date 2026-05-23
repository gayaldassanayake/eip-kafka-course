package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section08/internal/enrich"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: enrich.TopicUsers,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tiers := []string{"bronze", "silver", "gold"}
	for i := 0; i < 10; i++ {
		u := enrich.User{
			UserID:  fmt.Sprintf("U-%03d", i),
			Address: fmt.Sprintf("%d Main St", 100+i),
			Tier:    tiers[i%3],
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(u.UserID), Value: enrich.Marshal(u)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Println("published 10 user records")
}

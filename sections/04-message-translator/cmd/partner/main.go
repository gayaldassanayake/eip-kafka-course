package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section04/internal/translator"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	n := flag.Int("n", 5, "number of partner XML orders to publish")
	flag.Parse()

	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: translator.TopicSource,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < *n; i++ {
		id := fmt.Sprintf("P-%05d", i)
		body := fmt.Sprintf(
			`<order id="%s"><buyer email="u%d@partner.com" name="Buyer %d"/><total currency="USD">%.2f</total></order>`,
			id, i, i, 10+float64(i),
		)
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(id), Value: []byte(body)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
	}
	log.Printf("published %d partner XML orders", *n)
}

package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/eip-kafka-course/section01/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

const topic = "order-placed"

func main() {
	w := NewWriter(shared.Broker())
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for i := 0; i < 20; i++ {
		o := orders.Order{
			OrderID:  fmt.Sprintf("ORD-%03d", i%5), // 5 distinct orders, 4 events each
			UserID:   "user-42",
			Amount:   19.99 + float64(i),
			Currency: "USD",
			Event:    eventForSeq(i),
			Seq:      i,
		}
		if err := Publish(ctx, w, o); err != nil {
			log.Fatalf("publish: %v", err)
		}
		log.Printf("published %s seq=%d event=%s", o.OrderID, o.Seq, o.Event)
	}
}

// NewWriter returns a Writer that partitions by message key.
func NewWriter(broker string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
}

// Publish marshals the order and writes it with the order ID as the key.
func Publish(ctx context.Context, w *kafka.Writer, o orders.Order) error {
	body, err := o.Marshal()
	if err != nil {
		return err
	}
	return w.WriteMessages(ctx, kafka.Message{
		Key:   o.PartitionKey(),
		Value: body,
	})
}

func eventForSeq(i int) string {
	switch i % 4 {
	case 0:
		return "placed"
	case 1:
		return "paid"
	case 2:
		return "packed"
	default:
		return "shipped"
	}
}

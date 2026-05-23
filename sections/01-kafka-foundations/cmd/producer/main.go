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
			OrderID:  fmt.Sprintf("ORD-%03d", i%5),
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

// NewWriter returns a kafka-go Writer wired for this section.
//
// TODO:
//   - Set Addr from broker (use kafka.TCP)
//   - Set Topic = "order-placed"
//   - Set Balancer to &kafka.Hash{} so messages are routed by key
//   - RequiredAcks = kafka.RequireAll for durability
func NewWriter(broker string) *kafka.Writer {
	panic("TODO: build *kafka.Writer per the comments above")
}

// Publish marshals the order and writes it with the OrderID as the key.
//
// TODO: marshal `o`, then call w.WriteMessages with a kafka.Message whose
// Key = o.PartitionKey() and Value = the marshaled bytes.
func Publish(ctx context.Context, w *kafka.Writer, o orders.Order) error {
	panic("TODO: marshal o and write a kafka.Message keyed by o.PartitionKey()")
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

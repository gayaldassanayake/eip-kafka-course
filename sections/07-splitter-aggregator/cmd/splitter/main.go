package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section07/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: orders.TopicOrders,
		GroupID: "splitter", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicTasks, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	log.Println("[splitter] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		o, err := orders.Unmarshal[orders.Order](m.Value)
		if err != nil {
			continue
		}
		if err := emitTasks(ctx, w, o); err != nil {
			log.Printf("split %s: %v", o.OrderID, err)
		}
	}
}

// emitTasks splits one Order into N PickTask messages, one per line item.
//
// TODO: for each line item in o.Lines:
//   - Build a PickTask with TaskID = fmt.Sprintf("%s-%d", o.OrderID, i),
//     OrderID = o.OrderID, SKU/Qty from the line, Index = i, Total = len(o.Lines).
//   - Publish to orders.TopicTasks, KEYED BY o.OrderID so the aggregator
//     downstream gets co-located confirmations on the same partition.
//
// The key choice is the critical decision in this section: partitioning by
// orderId is what makes the per-order aggregation correct.
func emitTasks(ctx context.Context, w *kafka.Writer, o orders.Order) error {
	panic("TODO: split o.Lines into PickTask messages keyed by o.OrderID")
}

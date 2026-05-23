package main

import (
	"context"
	"fmt"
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
		for i, li := range o.Lines {
			t := orders.PickTask{
				TaskID:  fmt.Sprintf("%s-%d", o.OrderID, i),
				OrderID: o.OrderID,
				SKU:     li.SKU, Qty: li.Quantity,
				Index: i, Total: len(o.Lines),
			}
			// Key by OrderID so the aggregator (which uses orderId) gets co-located confirmations downstream too.
			if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.MustMarshal(t)}); err != nil {
				log.Printf("publish task: %v", err)
			}
		}
		log.Printf("split %s into %d tasks", o.OrderID, len(o.Lines))
	}
}

package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/eip-kafka-course/section07/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: orders.TopicConfirms,
		GroupID: "aggregator", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicReady, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	var mu sync.Mutex
	state := map[string]int{} // orderId -> confirmed so far

	log.Println("[aggregator] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		c, err := orders.Unmarshal[orders.PickConfirmed](m.Value)
		if err != nil {
			continue
		}
		mu.Lock()
		state[c.OrderID]++
		picked := state[c.OrderID]
		complete := picked == c.Total
		if complete {
			delete(state, c.OrderID)
		}
		mu.Unlock()

		if complete {
			ready := orders.OrderReady{OrderID: c.OrderID, PickedLines: picked}
			if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(c.OrderID), Value: orders.MustMarshal(ready)}); err != nil {
				log.Printf("publish ready: %v", err)
			} else {
				log.Printf("complete %s (%d lines)", c.OrderID, picked)
			}
		}
	}
}

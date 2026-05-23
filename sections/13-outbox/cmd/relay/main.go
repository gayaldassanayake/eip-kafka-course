package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eip-kafka-course/section13/internal/outbox"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	conn, err := pgx.Connect(ctx, outbox.DSN())
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)

	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	log.Println("[relay] polling outbox every 200ms...")
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		rows, err := outbox.Pending(ctx, conn, 100)
		if err != nil {
			log.Printf("pending: %v", err)
			continue
		}
		for _, r := range rows {
			if err := w.WriteMessages(ctx, kafka.Message{Topic: r.Topic, Key: r.Key, Value: r.Payload}); err != nil {
				log.Printf("publish row=%d: %v", r.ID, err)
				continue
			}
			if err := outbox.MarkDelivered(ctx, conn, r.ID); err != nil {
				log.Printf("mark row=%d: %v", r.ID, err)
				continue
			}
		}
		if len(rows) > 0 {
			log.Printf("[relay] shipped %d rows", len(rows))
		}
	}
}

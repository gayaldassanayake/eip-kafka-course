package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section14/internal/ledger"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	conn, err := pgx.Connect(ctx, ledger.DSN())
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)
	if err := ledger.Init(ctx, conn); err != nil {
		log.Fatalf("init: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: ledger.Topic,
		GroupID: "projector", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()

	log.Println("[projector] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		e, err := ledger.Unmarshal(m.Value)
		if err != nil {
			continue
		}
		if err := ledger.Apply(ctx, conn, e, m.Partition, m.Offset); err != nil {
			log.Printf("apply: %v", err)
		}
	}
}

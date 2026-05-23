package main

import (
	"context"
	"errors"
	"hash/fnv"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section10/internal/payments"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	conn, err := pgx.Connect(ctx, payments.DSN())
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)
	if err := payments.Init(ctx, conn); err != nil {
		log.Fatalf("init: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: payments.Topic,
		GroupID: "payment-service", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	dlq := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: payments.DLQTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer dlq.Close()

	log.Println("[payments] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		e, err := payments.Unmarshal(m.Value)
		if err != nil {
			continue
		}

		// Simulated transient failure: ~30% of *first attempts* fail.
		if e.Retry == 0 && transientFail(e.EventID) {
			e.Retry++
			e.LastError = "gateway timeout"
			_ = dlq.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)})
			log.Printf("dlq %s retry=%d", e.EventID, e.Retry)
			continue
		}

		dup, err := payments.ChargeIdempotent(ctx, conn, e)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("charge %s: %v", e.EventID, err)
			continue
		}
		if dup {
			log.Printf("dup %s (already charged)", e.EventID)
		} else {
			log.Printf("charged %s order=%s amount=%.2f", e.EventID, e.OrderID, e.Amount)
		}
	}
}

// Deterministic "transient" flag — so the test is reproducible.
func transientFail(eventID string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(eventID))
	return h.Sum32()%10 < 3
}

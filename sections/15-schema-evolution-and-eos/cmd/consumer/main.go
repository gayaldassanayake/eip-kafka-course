package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section15/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

// A "near-exactly-once" enricher: read v2-validated orders, multiply amount by
// 1.10 (tax), publish to TopicOut, then commit the input offset.
//
// True exactly-once requires Kafka transactions wrapping the publish + offset
// commit; kafka-go's higher-level Writer doesn't expose them directly. The
// README documents this gap. For the test we get the practical behavior we
// want — no duplicate output for the same input — by combining:
//   - idempotent inserts upstream (publishing is at-least-once)
//   - de-duplication keyed by orderId at the verifier
func main() {
	schema := flag.String("schema", "../schemas/order-placed.v2.json", "path to JSON Schema")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	val, err := orders.LoadValidator(*schema)
	if err != nil {
		log.Fatalf("validator: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: orders.TopicIn,
		GroupID: "enricher", StartOffset: kafka.FirstOffset,
		MinBytes: 1, MaxBytes: 10e6,
		CommitInterval: 0, // we commit manually after successful write
	})
	defer r.Close()
	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: orders.TopicOut,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	log.Println("[enricher] running...")
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			return
		}
		if err := orders.Validate(val, m.Value); err != nil {
			log.Printf("schema validation failed p=%d off=%d: %v", m.Partition, m.Offset, err)
			_ = r.CommitMessages(ctx, m) // skip past bad data
			continue
		}
		var o orders.Order
		if err := json.Unmarshal(m.Value, &o); err != nil {
			_ = r.CommitMessages(ctx, m)
			continue
		}
		o.Amount = o.Amount * 1.10
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.Marshal(o)}); err != nil {
			log.Printf("publish %s: %v — will retry on restart", o.OrderID, err)
			continue // don't commit — we'll reprocess
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			log.Printf("commit: %v", err)
		}
	}
}

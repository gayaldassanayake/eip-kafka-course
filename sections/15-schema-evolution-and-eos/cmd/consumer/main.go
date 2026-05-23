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
	"github.com/santhosh-tekuri/jsonschema/v5"
	"github.com/segmentio/kafka-go"
)

// "Near-exactly-once" enricher: validate input against the v2 schema,
// multiply amount by 1.10 (simulated tax), publish to TopicOut, THEN commit
// the input offset. Manual commit-after-write is what gives us at-most-once
// re-publish under normal operation; full EOS in Go needs the lower-level
// transactional API and is discussed in the README.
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
		CommitInterval: 0,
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
		if err := processAndCommit(ctx, r, w, val, m); err != nil {
			log.Printf("p=%d off=%d: %v", m.Partition, m.Offset, err)
		}
	}
}

// processAndCommit validates, transforms, publishes, and commits IN THAT ORDER.
// The order matters — see the explanation at the end.
//
// TODO:
//   1. Validate m.Value against `val` (orders.Validate). If invalid:
//      log, COMMIT (skip past the bad message), and return nil.
//   2. json.Unmarshal m.Value into orders.Order. On error: log + commit + return.
//   3. Multiply o.Amount by 1.10.
//   4. w.WriteMessages with Key=o.OrderID and Value=orders.Marshal(o).
//      If publish fails: DO NOT commit — return the error so we retry next loop.
//   5. r.CommitMessages(ctx, m).
//
// Why the order matters:
//   - Publish-then-crash-before-commit  → at-least-once (we re-publish)
//   - Commit-then-crash-before-publish  → at-most-once (we lost a message)
// True EOS wraps publish + commit in a single Kafka transaction, which is the
// gap the README documents.
func processAndCommit(ctx context.Context, r *kafka.Reader, w *kafka.Writer, val *jsonschema.Schema, m kafka.Message) error {
	_ = json.Unmarshal
	panic("TODO: implement per the comment block above")
}

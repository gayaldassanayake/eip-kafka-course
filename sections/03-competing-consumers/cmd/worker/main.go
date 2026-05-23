package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eip-kafka-course/section03/internal/work"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	id := flag.String("id", "worker-1", "instance id (just for log labelling)")
	dur := flag.Duration("work", 20*time.Millisecond, "simulated per-task duration")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := newReader(shared.Broker())
	defer r.Close()

	log.Printf("[%s] running", *id)
	count := 0
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		_ = m
		work.Simulate(*dur)
		count++
		if count%50 == 0 {
			log.Printf("[%s] processed %d tasks", *id, count)
		}
	}
}

// newReader builds the consumer-group reader.
//
// TODO: kafka.NewReader on work.Topic, GroupID=work.Group,
// StartOffset=kafka.FirstOffset. Multiple instances of THIS binary must share
// the load — the group ID is the magic that makes that happen.
//
// With more partitions than workers, Kafka splits partitions across workers.
// With more workers than partitions, the extras stay idle — that's the
// experimental observation this section invites.
func newReader(broker string) *kafka.Reader {
	panic("TODO: kafka.NewReader on work.Topic, GroupID=work.Group")
}

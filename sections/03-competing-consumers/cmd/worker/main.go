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

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{shared.Broker()},
		Topic:       work.Topic,
		GroupID:     work.Group,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1, MaxBytes: 10e6,
	})
	defer r.Close()

	log.Printf("[%s] running", *id)
	count := 0
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		t, _ := work.Unmarshal(m.Value)
		work.Simulate(*dur)
		count++
		if count%50 == 0 {
			log.Printf("[%s] processed %d tasks (last: %s p=%d off=%d)", *id, count, t.TaskID, m.Partition, m.Offset)
		}
	}
}

package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section09/internal/claimcheck"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	mc, err := claimcheck.NewClient()
	if err != nil {
		log.Fatalf("minio: %v", err)
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: claimcheck.Topic,
		GroupID: "return-handlers", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()

	log.Println("[consumer] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		ref, err := claimcheck.Unmarshal(m.Value)
		if err != nil {
			continue
		}
		blob, err := claimcheck.Download(ctx, mc, claimcheck.Bucket, ref.S3Key)
		if err != nil {
			log.Printf("download %s: %v", ref.S3Key, err)
			continue
		}
		log.Printf("processed return %s — fetched %d bytes from s3", ref.ReturnID, len(blob))
	}
}

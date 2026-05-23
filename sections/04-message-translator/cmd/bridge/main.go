package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section04/internal/translator"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{shared.Broker()},
		Topic:       translator.TopicSource,
		GroupID:     "translator",
		StartOffset: kafka.FirstOffset,
		MinBytes:    1, MaxBytes: 10e6,
	})
	defer r.Close()

	w := &kafka.Writer{
		Addr: kafka.TCP(shared.Broker()), Topic: translator.TopicDest,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	log.Println("[translator] running...")
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		out, err := translator.TranslateXML(m.Value)
		if err != nil {
			log.Printf("translate skip p=%d off=%d: %v", m.Partition, m.Offset, err)
			continue
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: out}); err != nil {
			log.Printf("write canonical: %v", err)
			continue
		}
		log.Printf("translated p=%d off=%d (%d bytes XML -> %d bytes JSON)", m.Partition, m.Offset, len(m.Value), len(out))
	}
}

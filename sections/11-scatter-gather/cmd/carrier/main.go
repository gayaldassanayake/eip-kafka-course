package main

import (
	"context"
	"flag"
	"hash/fnv"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eip-kafka-course/section11/internal/quote"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	name := flag.String("name", "fedex", "carrier name")
	slow := flag.Bool("slow", false, "simulate slow responses (>2s)")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: quote.TopicReq,
		GroupID: "carrier-" + *name, // each carrier is its own group → all carriers see every request
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: quote.TopicRes, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	log.Printf("[carrier %s] running (slow=%v)", *name, *slow)
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		req, err := quote.UnmarshalRequest(m.Value)
		if err != nil {
			continue
		}
		if *slow {
			time.Sleep(3 * time.Second)
		} else {
			time.Sleep(100 * time.Millisecond)
		}
		resp := quote.Response{
			CorrelationID: req.CorrelationID,
			Carrier:       *name,
			PriceCents:    price(*name, req.WeightKg),
			ETADays:       2 + int(req.WeightKg)%3,
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(req.CorrelationID), Value: quote.Marshal(resp)}); err != nil {
			log.Printf("publish: %v", err)
		}
	}
}

func price(carrier string, weight float64) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(carrier))
	base := 500 + int(h.Sum32()%500)
	return base + int(weight*100)
}

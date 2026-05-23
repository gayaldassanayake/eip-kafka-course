package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/eip-kafka-course/section08/internal/enrich"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cache := enrich.NewUserCache()

	// Side consumer: keep the user cache fresh from the compacted topic.
	go func() {
		ur := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{shared.Broker()}, Topic: enrich.TopicUsers,
			GroupID: "enricher-users", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		defer ur.Close()
		for {
			m, err := ur.ReadMessage(ctx)
			if err != nil {
				return
			}
			var u enrich.User
			if err := json.Unmarshal(m.Value, &u); err != nil {
				continue
			}
			cache.Put(u)
		}
	}()

	// Wait briefly for the cache to warm up. In production you'd consume to the
	// users topic's end offset before starting on orders.
	time.Sleep(2 * time.Second)
	log.Printf("[enricher] cache warmed with %d users", cache.Len())

	or := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: enrich.TopicThin,
		GroupID: "enricher-orders", StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer or.Close()
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: enrich.TopicEnriched, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	log.Println("[enricher] consuming orders...")
	for {
		m, err := or.ReadMessage(ctx)
		if err != nil {
			return
		}
		var thin enrich.ThinOrder
		if err := json.Unmarshal(m.Value, &thin); err != nil {
			continue
		}
		u, ok := cache.Get(thin.UserID)
		if !ok {
			log.Printf("[enricher] no user for %s (order %s) — skipping", thin.UserID, thin.OrderID)
			continue
		}
		out := enrich.EnrichedOrder{
			OrderID: thin.OrderID, UserID: thin.UserID,
			Amount: thin.Amount, Address: u.Address, Tier: u.Tier,
		}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(out.OrderID), Value: enrich.Marshal(out)}); err != nil {
			log.Printf("publish: %v", err)
		}
	}
}

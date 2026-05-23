package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section08/internal/enrich"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestEnricher(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureCompactedTopic(ctx, broker, enrich.TopicUsers, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, enrich.TopicThin, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, enrich.TopicEnriched, 3))

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// Publish users first.
	uw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: enrich.TopicUsers, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer uw.Close()
	tiers := []string{"bronze", "silver", "gold"}
	for i := 0; i < 10; i++ {
		u := enrich.User{UserID: fmt.Sprintf("U-%03d", i), Address: fmt.Sprintf("%d Main St", 100+i), Tier: tiers[i%3]}
		require.NoError(t, uw.WriteMessages(ctx, kafka.Message{Key: []byte(u.UserID), Value: enrich.Marshal(u)}))
	}

	// Start enricher (user cache + order consumer + producer of enriched).
	cache := enrich.NewUserCache()
	ur := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: enrich.TopicUsers,
		GroupID: "users" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer ur.Close()
	go func() {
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
	require.Eventually(t, func() bool { return cache.Len() == 10 }, 10*time.Second, 100*time.Millisecond, "cache should pick up 10 users")

	or := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: enrich.TopicThin,
		GroupID: "orders" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer or.Close()
	ew := &kafka.Writer{Addr: kafka.TCP(broker), Topic: enrich.TopicEnriched, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer ew.Close()
	go func() {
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
				continue
			}
			out := enrich.EnrichedOrder{OrderID: thin.OrderID, UserID: thin.UserID, Amount: thin.Amount, Address: u.Address, Tier: u.Tier}
			_ = ew.WriteMessages(ctx, kafka.Message{Key: []byte(out.OrderID), Value: enrich.Marshal(out)})
		}
	}()

	// Verifier.
	vr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: enrich.TopicEnriched,
		GroupID: "verify" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer vr.Close()
	var (
		mu  sync.Mutex
		got []enrich.EnrichedOrder
	)
	go func() {
		for {
			m, err := vr.ReadMessage(ctx)
			if err != nil {
				return
			}
			var e enrich.EnrichedOrder
			if err := json.Unmarshal(m.Value, &e); err != nil {
				continue
			}
			mu.Lock()
			got = append(got, e)
			mu.Unlock()
		}
	}()

	time.Sleep(1 * time.Second)

	// Publish thin orders.
	ow := &kafka.Writer{Addr: kafka.TCP(broker), Topic: enrich.TopicThin, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer ow.Close()
	for i := 0; i < 10; i++ {
		o := enrich.ThinOrder{OrderID: fmt.Sprintf("ORD-%03d", i), UserID: fmt.Sprintf("U-%03d", i), Amount: 10 + float64(i)}
		body, _ := json.Marshal(o)
		require.NoError(t, ow.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: body}))
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= 10
	}, 30*time.Second, 100*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, 10)
	for _, e := range got {
		require.NotEmpty(t, e.Address)
		require.Contains(t, []string{"bronze", "silver", "gold"}, e.Tier)
	}
}

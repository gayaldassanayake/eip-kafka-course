package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section04/internal/translator"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestTranslator(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, translator.TopicSource, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, translator.TopicDest, 3))

	// Spawn an in-test translator (mirrors what cmd/bridge does).
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       translator.TopicSource,
		GroupID:     fmt.Sprintf("translator-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	w := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: translator.TopicDest,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			out, err := translator.TranslateXML(m.Value)
			if err != nil {
				continue
			}
			_ = w.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: out})
		}
	}()

	// Consume canonical output BEFORE publishing so we don't miss anything.
	cr := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       translator.TopicDest,
		GroupID:     fmt.Sprintf("verify-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer cr.Close()

	var (
		mu  sync.Mutex
		got []translator.CanonicalOrder
	)
	go func() {
		for {
			m, err := cr.ReadMessage(ctx)
			if err != nil {
				return
			}
			var c translator.CanonicalOrder
			if err := json.Unmarshal(m.Value, &c); err != nil {
				continue
			}
			mu.Lock()
			got = append(got, c)
			mu.Unlock()
		}
	}()

	time.Sleep(2 * time.Second)

	// Publish partner XML.
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: translator.TopicSource, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	const n = 5
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("P-%05d", i)
		body := fmt.Sprintf(`<order id="%s"><buyer email="u%d@p.com" name="B %d"/><total currency="USD">%.2f</total></order>`, id, i, i, 10+float64(i))
		require.NoError(t, pw.WriteMessages(ctx, kafka.Message{Key: []byte(id), Value: []byte(body)}))
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= n
	}, 30*time.Second, 100*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, n)
	for _, c := range got {
		require.NotEmpty(t, c.OrderID)
		require.NotContains(t, c.OrderID, "P-", "canonical OrderID should strip the P- prefix")
		require.Equal(t, "USD", c.Currency)
		require.Greater(t, c.Amount, 0.0)
	}
}

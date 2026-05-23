package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section06/internal/filter"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestFilter(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, filter.TopicIn, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, filter.TopicOut, 3))

	// Start filter goroutine.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: filter.TopicIn,
		GroupID: fmt.Sprintf("filter-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	out := &kafka.Writer{Addr: kafka.TCP(broker), Topic: filter.TopicOut, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer out.Close()
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			o, err := filter.Unmarshal(m.Value)
			if err != nil {
				continue
			}
			if !filter.KeepOrder(o) {
				continue
			}
			_ = out.WriteMessages(ctx, kafka.Message{Key: m.Key, Value: m.Value})
		}
	}()

	// Verifier consumer.
	vr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: filter.TopicOut,
		GroupID: fmt.Sprintf("verify-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer vr.Close()
	var (
		mu  sync.Mutex
		got []filter.Order
	)
	go func() {
		for {
			m, err := vr.ReadMessage(ctx)
			if err != nil {
				return
			}
			o, _ := filter.Unmarshal(m.Value)
			mu.Lock()
			got = append(got, o)
			mu.Unlock()
		}
	}()

	time.Sleep(2 * time.Second)

	// Publish: 12 legit + 5 test + 3 sub-$1 = 20 input, 12 expected output.
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: filter.TopicIn, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	put := func(o filter.Order) {
		body, _ := o.Marshal()
		require.NoError(t, pw.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: body}))
	}
	for i := 0; i < 12; i++ {
		put(filter.Order{OrderID: fmt.Sprintf("L-%d", i), Email: fmt.Sprintf("u%d@example.com", i), Amount: 10 + float64(i)})
	}
	for i := 0; i < 5; i++ {
		put(filter.Order{OrderID: fmt.Sprintf("T-%d", i), Email: fmt.Sprintf("qa%d@test.example", i), Amount: 50})
	}
	for i := 0; i < 3; i++ {
		put(filter.Order{OrderID: fmt.Sprintf("S-%d", i), Email: fmt.Sprintf("u%d@example.com", i), Amount: 0.50})
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= 12
	}, 30*time.Second, 100*time.Millisecond)

	// Drain a tick more in case extra survivors slipped through.
	time.Sleep(2 * time.Second)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, 12, "exactly 12 legit orders should survive")
	for _, o := range got {
		require.NotContains(t, o.Email, "@test.example")
		require.GreaterOrEqual(t, o.Amount, 1.0)
	}
}

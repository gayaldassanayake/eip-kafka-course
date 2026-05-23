package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section05/internal/routing"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestRouter(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for _, top := range []string{routing.TopicIn, routing.TopicUS, routing.TopicEU, routing.TopicAPAC} {
		require.NoError(t, shared.EnsureTopic(ctx, broker, top, 3))
	}

	// Start router goroutine.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: routing.TopicIn,
		GroupID:     fmt.Sprintf("router-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	out := &kafka.Writer{Addr: kafka.TCP(broker), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer out.Close()
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			o, err := routing.Unmarshal(m.Value)
			if err != nil {
				continue
			}
			dest, err := routing.Route(o)
			if err != nil {
				continue
			}
			_ = out.WriteMessages(ctx, kafka.Message{Topic: dest, Key: m.Key, Value: m.Value})
		}
	}()

	// Verifier consumers per destination.
	var (
		mu     sync.Mutex
		counts = map[string][]string{} // topic -> orderIds seen
	)
	start := func(topic string) {
		vr := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: topic,
			GroupID:     fmt.Sprintf("verify-%s-%d", topic, time.Now().UnixNano()),
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = vr.Close() })
		go func() {
			for {
				m, err := vr.ReadMessage(ctx)
				if err != nil {
					return
				}
				o, _ := routing.Unmarshal(m.Value)
				mu.Lock()
				counts[topic] = append(counts[topic], o.OrderID)
				mu.Unlock()
			}
		}()
	}
	for _, topic := range []string{routing.TopicUS, routing.TopicEU, routing.TopicAPAC} {
		start(topic)
	}

	time.Sleep(2 * time.Second)

	// Publish 30 orders, 10 per region.
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: routing.TopicIn, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	regions := []string{"US", "EU", "APAC"}
	for i := 0; i < 30; i++ {
		o := routing.Order{OrderID: fmt.Sprintf("ORD-%04d", i), Region: regions[i%3], Amount: 1}
		body, _ := o.Marshal()
		require.NoError(t, pw.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: body}))
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(counts[routing.TopicUS]) >= 10 && len(counts[routing.TopicEU]) >= 10 && len(counts[routing.TopicAPAC]) >= 10
	}, 30*time.Second, 100*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, counts[routing.TopicUS], 10)
	require.Len(t, counts[routing.TopicEU], 10)
	require.Len(t, counts[routing.TopicAPAC], 10)
}

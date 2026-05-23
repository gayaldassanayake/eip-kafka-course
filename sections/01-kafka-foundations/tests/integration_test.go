package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/eip-kafka-course/section01/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

const topic = "order-placed"

// TestPerOrderOrdering verifies that for every orderId, events arrive in
// publish order. This is the core acceptance criterion of section 01: if you
// partition by orderId, Kafka guarantees per-key ordering.
func TestPerOrderOrdering(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, topic, 3))

	w := &kafka.Writer{
		Addr:         kafka.TCP(broker),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()

	const numOrders = 10
	const eventsPerOrder = 5
	total := numOrders * eventsPerOrder

	// Publish: interleave events across orderIds.
	for seq := 0; seq < eventsPerOrder; seq++ {
		for i := 0; i < numOrders; i++ {
			o := orders.Order{
				OrderID: fmt.Sprintf("ORD-%03d", i),
				Seq:     seq,
				Event:   fmt.Sprintf("step-%d", seq),
				Amount:  1,
			}
			body, _ := o.Marshal()
			require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: o.PartitionKey(), Value: body}))
		}
	}

	// Read back using a fresh consumer group so we get history.
	group := fmt.Sprintf("test-%d", time.Now().UnixNano())
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     group,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	seenSeq := make(map[string]int) // orderId -> last seq seen
	for i := 0; i < total; i++ {
		readCtx, readCancel := context.WithTimeout(ctx, 10*time.Second)
		m, err := r.ReadMessage(readCtx)
		readCancel()
		require.NoError(t, err)

		o, err := orders.Unmarshal(m.Value)
		require.NoError(t, err)

		prev, ok := seenSeq[o.OrderID]
		if ok {
			require.Equal(t, prev+1, o.Seq,
				"order %s went backwards or skipped: prev=%d got=%d (partition=%d)",
				o.OrderID, prev, o.Seq, m.Partition)
		} else {
			require.Equal(t, 0, o.Seq, "first event for %s should be seq=0", o.OrderID)
		}
		seenSeq[o.OrderID] = o.Seq
	}

	require.Len(t, seenSeq, numOrders)
	for id, last := range seenSeq {
		require.Equal(t, eventsPerOrder-1, last, "order %s missing events", id)
	}
}

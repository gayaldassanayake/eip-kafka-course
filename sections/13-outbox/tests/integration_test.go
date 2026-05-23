package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section13/internal/outbox"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestOutbox(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, outbox.Topic, 3))

	conn, err := pgx.Connect(ctx, outbox.DSN())
	require.NoError(t, err)
	defer conn.Close(ctx)
	require.NoError(t, outbox.Init(ctx, conn))
	_, _ = conn.Exec(ctx, `TRUNCATE orders, outbox RESTART IDENTITY`)

	// Subscribe before publishing to avoid missing messages.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: outbox.Topic,
		GroupID:     fmt.Sprintf("outbox-verify-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	var (
		mu  sync.Mutex
		got []outbox.OrderEvent
	)
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			var o outbox.OrderEvent
			if err := json.Unmarshal(m.Value, &o); err != nil {
				continue
			}
			mu.Lock()
			got = append(got, o)
			mu.Unlock()
		}
	}()

	// Start relay in-test (mirrors cmd/relay).
	relayConn, err := pgx.Connect(ctx, outbox.DSN())
	require.NoError(t, err)
	defer relayConn.Close(ctx)
	w := &kafka.Writer{Addr: kafka.TCP(broker), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	go func() {
		tk := time.NewTicker(100 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
			}
			rows, err := outbox.Pending(ctx, relayConn, 100)
			if err != nil {
				continue
			}
			for _, row := range rows {
				if err := w.WriteMessages(ctx, kafka.Message{Topic: row.Topic, Key: row.Key, Value: row.Payload}); err != nil {
					continue
				}
				_ = outbox.MarkDelivered(ctx, relayConn, row.ID)
			}
		}
	}()

	time.Sleep(1 * time.Second)

	const n = 10
	for i := 0; i < n; i++ {
		o := outbox.OrderEvent{OrderID: fmt.Sprintf("ORD-%04d", i), UserID: "U-1", Amount: 10 + float64(i)}
		require.NoError(t, outbox.PlaceOrder(ctx, conn, o))
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == n
	}, 30*time.Second, 100*time.Millisecond, "expected %d kafka messages", n)

	require.Eventually(t, func() bool {
		c, err := outbox.CountUndelivered(ctx, conn)
		return err == nil && c == 0
	}, 10*time.Second, 100*time.Millisecond, "all outbox rows should be delivered")

	var rowCount int
	require.NoError(t, conn.QueryRow(ctx, `SELECT COUNT(*) FROM orders`).Scan(&rowCount))
	require.Equal(t, n, rowCount)
}

package tests

import (
	"context"
	"fmt"
	"hash/fnv"
	"testing"
	"time"

	"github.com/eip-kafka-course/section10/internal/payments"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestDLQAndIdempotency(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, payments.Topic, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, payments.DLQTopic, 3))

	conn, err := pgx.Connect(ctx, payments.DSN())
	require.NoError(t, err, "Postgres must be running — uncomment in docker-compose.yml")
	defer conn.Close(ctx)
	require.NoError(t, payments.Init(ctx, conn))

	// Clean slate.
	_, _ = conn.Exec(ctx, `TRUNCATE idempotency, payments`)

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// Payment consumer with simulated transient errors.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: payments.Topic,
		GroupID: "payment-service" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	dlq := &kafka.Writer{Addr: kafka.TCP(broker), Topic: payments.DLQTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer dlq.Close()
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			e, err := payments.Unmarshal(m.Value)
			if err != nil {
				continue
			}
			if e.Retry == 0 && transient(e.EventID) {
				e.Retry++
				e.LastError = "gateway timeout"
				_ = dlq.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)})
				continue
			}
			_, _ = payments.ChargeIdempotent(ctx, conn, e)
		}
	}()

	// Retry worker draining DLQ back to payments.
	dr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: payments.DLQTopic,
		GroupID: "dlq-retry" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer dr.Close()
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: payments.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	go func() {
		for {
			m, err := dr.ReadMessage(ctx)
			if err != nil {
				return
			}
			e, _ := payments.Unmarshal(m.Value)
			time.Sleep(100 * time.Millisecond)
			_ = pw.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)})
		}
	}()

	time.Sleep(2 * time.Second)

	// Publish 20 unique payments. Also publish each one a second time to
	// simulate Kafka redelivery; idempotency must absorb those.
	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: payments.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	const n = 20
	for i := 0; i < n; i++ {
		e := payments.Event{
			EventID: fmt.Sprintf("EVT-%05d", i),
			OrderID: fmt.Sprintf("ORD-%04d", i),
			UserID:  fmt.Sprintf("U-%d", i%5),
			Amount:  10 + float64(i),
		}
		require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)}))
		// duplicate to simulate at-least-once
		require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: payments.Marshal(e)}))
	}

	require.Eventually(t, func() bool {
		c, err := payments.CountPayments(ctx, conn)
		if err != nil {
			return false
		}
		return c == n
	}, 60*time.Second, 500*time.Millisecond, "should land exactly %d payment rows", n)

	// Spot check: no order has been charged twice.
	for i := 0; i < n; i++ {
		c, err := payments.CountForOrder(ctx, conn, fmt.Sprintf("ORD-%04d", i))
		require.NoError(t, err)
		require.Equal(t, 1, c, "order %d charged %d times", i, c)
	}
}

func transient(id string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return h.Sum32()%10 < 3
}

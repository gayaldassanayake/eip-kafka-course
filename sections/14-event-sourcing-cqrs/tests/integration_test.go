package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/eip-kafka-course/section14/internal/ledger"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestEventSourcingCQRS(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, ledger.Topic, 3))

	conn, err := pgx.Connect(ctx, ledger.DSN())
	require.NoError(t, err)
	defer conn.Close(ctx)
	require.NoError(t, ledger.Init(ctx, conn))
	_, _ = conn.Exec(ctx, `TRUNCATE balances, projector_offsets`)

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// Projector goroutine.
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: ledger.Topic,
		GroupID: "projector" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r.Close()
	go func() {
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			e, err := ledger.Unmarshal(m.Value)
			if err != nil {
				continue
			}
			_ = ledger.Apply(ctx, conn, e, m.Partition, m.Offset)
		}
	}()

	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: ledger.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	emit := func(e ledger.Event) {
		body, _ := e.Marshal()
		require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: []byte(e.AccountID), Value: body}))
	}

	emit(ledger.Event{EventID: "1", AccountID: "A", Kind: "deposited", AmountCt: 10000})
	emit(ledger.Event{EventID: "2", AccountID: "A", Kind: "deposited", AmountCt: 5000})
	emit(ledger.Event{EventID: "3", AccountID: "A", Kind: "withdrawn", AmountCt: 3000})
	emit(ledger.Event{EventID: "4", AccountID: "B", Kind: "deposited", AmountCt: 20000})

	require.Eventually(t, func() bool {
		a, _ := ledger.Balance(ctx, conn, "A")
		b, _ := ledger.Balance(ctx, conn, "B")
		return a == 12000 && b == 20000
	}, 30*time.Second, 200*time.Millisecond, "balances should reflect events")

	// Replay: wipe the read model and a fresh projector replays the same events.
	_, _ = conn.Exec(ctx, `TRUNCATE balances, projector_offsets`)
	r2 := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: ledger.Topic,
		GroupID: "replay" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer r2.Close()
	go func() {
		for {
			m, err := r2.ReadMessage(ctx)
			if err != nil {
				return
			}
			e, err := ledger.Unmarshal(m.Value)
			if err != nil {
				continue
			}
			_ = ledger.Apply(ctx, conn, e, m.Partition, m.Offset)
		}
	}()
	require.Eventually(t, func() bool {
		a, _ := ledger.Balance(ctx, conn, "A")
		b, _ := ledger.Balance(ctx, conn, "B")
		return a == 12000 && b == 20000
	}, 30*time.Second, 200*time.Millisecond, "replay should produce identical balances")
}

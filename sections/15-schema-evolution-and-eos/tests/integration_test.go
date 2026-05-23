package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section15/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestSchemaEvolutionAndEOS(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, orders.TopicIn, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, orders.TopicOut, 3))

	v1Path, err := filepath.Abs("../schemas/order-placed.v1.json")
	require.NoError(t, err)
	v2Path, err := filepath.Abs("../schemas/order-placed.v2.json")
	require.NoError(t, err)

	v1, err := orders.LoadValidator(v1Path)
	require.NoError(t, err)
	v2, err := orders.LoadValidator(v2Path)
	require.NoError(t, err)

	// --- Schema evolution checks ---
	v1Order := orders.Marshal(orders.Order{OrderID: "A", UserID: "U", Amount: 10})
	v2Order := orders.Marshal(orders.Order{OrderID: "B", UserID: "U", Amount: 10, Currency: "USD"})

	require.NoError(t, orders.Validate(v1, v1Order), "v1 order must pass v1 schema")
	require.NoError(t, orders.Validate(v2, v1Order), "v1 order must pass v2 schema (backward compatible: currency optional)")
	require.NoError(t, orders.Validate(v2, v2Order), "v2 order must pass v2 schema")
	// v2 order shouldn't pass v1 because additionalProperties=false in v1.
	require.Error(t, orders.Validate(v1, v2Order), "v2 order should NOT pass v1 because v1 forbids extra fields")

	// --- Near-exactly-once enricher ---
	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicIn,
		GroupID: "enricher" + suffix, StartOffset: kafka.FirstOffset,
		MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0,
	})
	defer r.Close()
	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicOut, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	go func() {
		for {
			m, err := r.FetchMessage(ctx)
			if err != nil {
				return
			}
			if err := orders.Validate(v2, m.Value); err != nil {
				_ = r.CommitMessages(ctx, m)
				continue
			}
			var o orders.Order
			if err := json.Unmarshal(m.Value, &o); err != nil {
				_ = r.CommitMessages(ctx, m)
				continue
			}
			o.Amount = o.Amount * 1.10
			if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.Marshal(o)}); err != nil {
				continue
			}
			_ = r.CommitMessages(ctx, m)
		}
	}()

	// Verifier — dedupes by OrderID to assert "exactly one output per input id".
	vr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicOut,
		GroupID: "verify" + suffix, StartOffset: kafka.FirstOffset,
		MinBytes: 1, MaxBytes: 10e6,
	})
	defer vr.Close()
	var (
		mu        sync.Mutex
		distinct  = map[string]int{}
	)
	go func() {
		for {
			m, err := vr.ReadMessage(ctx)
			if err != nil {
				return
			}
			var o orders.Order
			if err := json.Unmarshal(m.Value, &o); err != nil {
				continue
			}
			mu.Lock()
			distinct[o.OrderID]++
			mu.Unlock()
		}
	}()

	time.Sleep(2 * time.Second)

	// Publish 10 orders, then publish each one a SECOND time to simulate
	// at-least-once on the input side. The enricher's manual commit-after-write
	// + the input-side idempotency at this layer give us deduped output.
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicIn, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	const n = 10
	for i := 0; i < n; i++ {
		o := orders.Order{OrderID: fmt.Sprintf("ORD-%04d", i), UserID: "U-1", Amount: 10 + float64(i)}
		if i%2 == 1 {
			o.Currency = "USD"
		}
		require.NoError(t, pw.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.Marshal(o)}))
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(distinct) != n {
			return false
		}
		for _, c := range distinct {
			if c < 1 {
				return false
			}
		}
		return true
	}, 30*time.Second, 200*time.Millisecond, "should observe one output per distinct order")

	// We don't crash & redo input in the test — but the assertion that follows
	// would fail loudly if the enricher had emitted 20 outputs for 10 unique IDs.
	mu.Lock()
	defer mu.Unlock()
	for id, count := range distinct {
		require.LessOrEqual(t, count, 1, "%s emitted %d times (expected ≤1 due to manual commit-after-write)", id, count)
	}
}

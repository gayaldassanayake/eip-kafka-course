package tests

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eip-kafka-course/section03/internal/work"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestCompetingConsumers(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, work.Topic, 6))

	const numTasks = 600
	const workers = 4
	const perTask = 20 * time.Millisecond

	// Use a fresh group so the test is repeatable.
	group := fmt.Sprintf("%s-%d", work.Group, time.Now().UnixNano())

	// Start 4 workers in the same group. Each one tracks its own processed count.
	var (
		mu       sync.Mutex
		seen     = map[string]struct{}{}
		perInst  = make([]atomic.Int64, workers)
		started  = make(chan struct{}, workers)
	)

	for i := 0; i < workers; i++ {
		idx := i
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers:     []string{broker},
			Topic:       work.Topic,
			GroupID:     group,
			StartOffset: kafka.FirstOffset,
			MinBytes:    1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })

		go func() {
			started <- struct{}{}
			for {
				m, err := r.ReadMessage(ctx)
				if err != nil {
					return
				}
				task, _ := work.Unmarshal(m.Value)
				work.Simulate(perTask)
				perInst[idx].Add(1)
				mu.Lock()
				seen[task.TaskID] = struct{}{}
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < workers; i++ {
		<-started
	}
	time.Sleep(2 * time.Second) // let rebalance settle

	// Publish.
	w := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: work.Topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, BatchSize: 100,
	}
	defer w.Close()

	msgs := make([]kafka.Message, 0, numTasks)
	for i := 0; i < numTasks; i++ {
		task := work.Task{TaskID: fmt.Sprintf("T-%06d", i), ItemSKU: "SKU-1", Quantity: 1}
		body, _ := task.Marshal()
		msgs = append(msgs, kafka.Message{Key: task.Key(), Value: body})
	}
	start := time.Now()
	require.NoError(t, w.WriteMessages(ctx, msgs...))

	// Wait for completion.
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(seen) == numTasks
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	wall := time.Since(start)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, seen, numTasks, "every task should be processed exactly once across workers")

	// Distribution check — no single worker did >60% of the work.
	var total int64
	for i := range perInst {
		total += perInst[i].Load()
	}
	require.EqualValues(t, numTasks, total)
	for i := range perInst {
		share := float64(perInst[i].Load()) / float64(total)
		t.Logf("worker %d processed %d (%.1f%%)", i, perInst[i].Load(), share*100)
		require.Less(t, share, 0.60, "worker %d hogged the work — bad partition distribution", i)
	}

	// Speedup check — sequential time would be numTasks * perTask = 12s.
	// With 4 workers we want at least 2× speedup, so under 6s.
	sequential := time.Duration(numTasks) * perTask
	require.Less(t, wall, sequential/2,
		"expected at least 2x speedup; sequential=%v wall=%v", sequential, wall)
	t.Logf("wall=%v sequential=%v speedup=%.1fx", wall, sequential, float64(sequential)/float64(wall))
}

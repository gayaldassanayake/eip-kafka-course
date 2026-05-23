package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section07/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestSplitterAggregator(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for _, top := range []string{orders.TopicOrders, orders.TopicTasks, orders.TopicConfirms, orders.TopicReady} {
		require.NoError(t, shared.EnsureTopic(ctx, broker, top, 3))
	}

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// --- Splitter goroutine ---
	sr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicOrders,
		GroupID: "splitter" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer sr.Close()
	tw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicTasks, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer tw.Close()
	go func() {
		for {
			m, err := sr.ReadMessage(ctx)
			if err != nil {
				return
			}
			o, err := orders.Unmarshal[orders.Order](m.Value)
			if err != nil {
				continue
			}
			for i, li := range o.Lines {
				t := orders.PickTask{
					TaskID: fmt.Sprintf("%s-%d", o.OrderID, i), OrderID: o.OrderID,
					SKU: li.SKU, Qty: li.Quantity, Index: i, Total: len(o.Lines),
				}
				_ = tw.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.MustMarshal(t)})
			}
		}
	}()

	// --- Simulated warehouse picker: read pick-tasks, emit pick-confirmed ---
	tr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicTasks,
		GroupID: "picker" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer tr.Close()
	cw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicConfirms, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer cw.Close()
	go func() {
		for {
			m, err := tr.ReadMessage(ctx)
			if err != nil {
				return
			}
			task, err := orders.Unmarshal[orders.PickTask](m.Value)
			if err != nil {
				continue
			}
			cf := orders.PickConfirmed{TaskID: task.TaskID, OrderID: task.OrderID, Total: task.Total}
			_ = cw.WriteMessages(ctx, kafka.Message{Key: []byte(task.OrderID), Value: orders.MustMarshal(cf)})
		}
	}()

	// --- Aggregator goroutine ---
	cr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicConfirms,
		GroupID: "aggregator" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer cr.Close()
	rw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicReady, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer rw.Close()
	state := map[string]int{}
	var stateMu sync.Mutex
	go func() {
		for {
			m, err := cr.ReadMessage(ctx)
			if err != nil {
				return
			}
			c, err := orders.Unmarshal[orders.PickConfirmed](m.Value)
			if err != nil {
				continue
			}
			stateMu.Lock()
			state[c.OrderID]++
			picked := state[c.OrderID]
			complete := picked == c.Total
			if complete {
				delete(state, c.OrderID)
			}
			stateMu.Unlock()
			if complete {
				ready := orders.OrderReady{OrderID: c.OrderID, PickedLines: picked}
				_ = rw.WriteMessages(ctx, kafka.Message{Key: []byte(c.OrderID), Value: orders.MustMarshal(ready)})
			}
		}
	}()

	// --- Verifier: collect ready events ---
	vr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: orders.TopicReady,
		GroupID: "verify" + suffix, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer vr.Close()
	var (
		mu       sync.Mutex
		readySet = map[string]int{}
	)
	go func() {
		for {
			m, err := vr.ReadMessage(ctx)
			if err != nil {
				return
			}
			r, _ := orders.Unmarshal[orders.OrderReady](m.Value)
			mu.Lock()
			readySet[r.OrderID] = r.PickedLines
			mu.Unlock()
		}
	}()

	time.Sleep(2 * time.Second)

	// --- Publish orders ---
	pw := &kafka.Writer{Addr: kafka.TCP(broker), Topic: orders.TopicOrders, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer pw.Close()
	expected := map[string]int{}
	lineCounts := []int{2, 3, 1, 4, 2}
	for i, n := range lineCounts {
		o := orders.Order{OrderID: fmt.Sprintf("ORD-%03d", i)}
		for j := 0; j < n; j++ {
			o.Lines = append(o.Lines, orders.LineItem{SKU: fmt.Sprintf("SKU-%d", j), Quantity: 1})
		}
		require.NoError(t, pw.WriteMessages(ctx, kafka.Message{Key: []byte(o.OrderID), Value: orders.MustMarshal(o)}))
		expected[o.OrderID] = n
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(readySet) == len(expected)
	}, 40*time.Second, 200*time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, expected, readySet, "every order should be ready with the right line count")
}

package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section02/internal/orders"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

const topic = "order-placed"

// TestChannels publishes N orders and asserts:
//   - the warehouse group (3 instances) processes each order exactly once
//   - the analytics group (1 instance) sees every order
//   - the email group (1 instance) also sees every order, independently
func TestChannels(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, topic, 3))

	// Use fresh group names so the test is repeatable.
	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())
	warehouseGroup := "warehouse" + suffix
	analyticsGroup := "analytics" + suffix
	emailGroup := "email" + suffix

	const numOrders = 30

	// Counters for the three groups.
	var (
		mu                sync.Mutex
		warehouseSeen     = map[string]int{} // orderId -> count across warehouse instances
		analyticsSeen     = map[string]int{}
		emailSeen         = map[string]int{}
		warehouseInstance = map[string]int{} // partition -> count, just to show distribution
	)

	// Build readers BEFORE publishing so the groups exist with assigned partitions.
	startReader := func(group string, instances int, seen map[string]int, label string) {
		for i := 0; i < instances; i++ {
			r := orders.NewReader(group, topic)
			t.Cleanup(func() { _ = r.Close() })
			go func(idx int) {
				for {
					m, err := r.ReadMessage(ctx)
					if err != nil {
						return
					}
					o, _ := orders.Unmarshal(m.Value)
					mu.Lock()
					seen[o.OrderID]++
					if label == "warehouse" {
						warehouseInstance[fmt.Sprintf("instance-%d", idx)]++
					}
					mu.Unlock()
				}
			}(i)
		}
	}
	startReader(warehouseGroup, 3, warehouseSeen, "warehouse")
	startReader(analyticsGroup, 1, analyticsSeen, "analytics")
	startReader(emailGroup, 1, emailSeen, "email")

	// Give the groups a moment to join and get partition assignments.
	time.Sleep(2 * time.Second)

	// Publish.
	w := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: topic,
		Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
	}
	defer w.Close()
	for i := 0; i < numOrders; i++ {
		o := orders.Order{OrderID: fmt.Sprintf("ORD-%04d", i), Amount: 1, Email: "x@y"}
		body, _ := o.Marshal()
		require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: o.Key(), Value: body}))
	}

	// Wait until all three groups have seen everything.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(warehouseSeen) == numOrders && len(analyticsSeen) == numOrders && len(emailSeen) == numOrders
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()

	require.Len(t, warehouseSeen, numOrders, "warehouse group must see every distinct order across its 3 instances")
	for id, c := range warehouseSeen {
		require.Equal(t, 1, c, "warehouse group must process each order exactly once: %s seen %d times", id, c)
	}
	require.Len(t, analyticsSeen, numOrders, "analytics (separate group) must see every order")
	require.Len(t, emailSeen, numOrders, "email (separate group) must see every order")

	t.Logf("warehouse partition distribution: %+v", warehouseInstance)
}

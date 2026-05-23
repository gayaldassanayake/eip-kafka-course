package tests

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section11/internal/quote"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestScatterGather(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.NoError(t, shared.EnsureTopic(ctx, broker, quote.TopicReq, 3))
	require.NoError(t, shared.EnsureTopic(ctx, broker, quote.TopicRes, 3))

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// Three "carriers". DHL is slow (>2s) so the deadline-aware gatherer must drop it.
	startCarrier := func(name string, slow bool) {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: quote.TopicReq,
			GroupID:     "carrier-" + name + suffix,
			StartOffset: kafka.LastOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })
		w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: quote.TopicRes, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
		t.Cleanup(func() { _ = w.Close() })
		go func() {
			for {
				m, err := r.ReadMessage(ctx)
				if err != nil {
					return
				}
				req, err := quote.UnmarshalRequest(m.Value)
				if err != nil {
					continue
				}
				if slow {
					time.Sleep(3 * time.Second)
				} else {
					time.Sleep(100 * time.Millisecond)
				}
				h := fnv.New32a()
				_, _ = h.Write([]byte(name))
				resp := quote.Response{CorrelationID: req.CorrelationID, Carrier: name, PriceCents: 500 + int(h.Sum32()%500) + int(req.WeightKg*100), ETADays: 3}
				_ = w.WriteMessages(ctx, kafka.Message{Key: []byte(req.CorrelationID), Value: quote.Marshal(resp)})
			}
		}()
	}
	startCarrier("fedex", false)
	startCarrier("ups", false)
	startCarrier("dhl", true)

	// Gatherer.
	gr := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: quote.TopicRes,
		GroupID: "gather" + suffix, StartOffset: kafka.LastOffset, MinBytes: 1, MaxBytes: 10e6,
	})
	defer gr.Close()
	var (
		gmu   sync.Mutex
		chans = map[string]chan quote.Response{}
	)
	go func() {
		for {
			m, err := gr.ReadMessage(ctx)
			if err != nil {
				return
			}
			r, err := quote.UnmarshalResponse(m.Value)
			if err != nil {
				continue
			}
			gmu.Lock()
			ch := chans[r.CorrelationID]
			gmu.Unlock()
			if ch != nil {
				select {
				case ch <- r:
				default:
				}
			}
		}
	}()

	time.Sleep(2 * time.Second) // let groups join

	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: quote.TopicReq, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	// Drive 5 requests, each with its own correlation id.
	var (
		mu   sync.Mutex
		bests []quote.Response
	)
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		corr := fmt.Sprintf("CORR-%d-%d", i, time.Now().UnixNano())
		ch := make(chan quote.Response, 3)
		gmu.Lock()
		chans[corr] = ch
		gmu.Unlock()
		req := quote.Request{CorrelationID: corr, OrderID: fmt.Sprintf("ORD-%d", i), WeightKg: float64(i + 1)}
		require.NoError(t, w.WriteMessages(ctx, kafka.Message{Key: []byte(corr), Value: quote.Marshal(req)}))

		go func() {
			defer wg.Done()
			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			var best quote.Response
			have := false
			for {
				select {
				case r := <-ch:
					if !have || r.PriceCents < best.PriceCents {
						best = r
						have = true
					}
				case <-timer.C:
					if have {
						mu.Lock()
						bests = append(bests, best)
						mu.Unlock()
					}
					return
				}
			}
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, bests, 5, "every request should yield at least one quote within deadline")
	for _, b := range bests {
		require.NotEqual(t, "dhl", b.Carrier, "DHL is slow — should never beat the deadline")
	}
}

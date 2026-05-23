package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/eip-kafka-course/section11/internal/quote"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

// Gatherer subscribes to quote-responses once and exposes a per-correlation
// channel so multiple in-flight requests can be served concurrently.
type Gatherer struct {
	mu     sync.Mutex
	chans  map[string]chan quote.Response
	reader *kafka.Reader
}

func NewGatherer() *Gatherer {
	return &Gatherer{
		chans: make(map[string]chan quote.Response),
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{shared.Broker()}, Topic: quote.TopicRes,
			GroupID:     fmt.Sprintf("requester-%d", time.Now().UnixNano()),
			StartOffset: kafka.LastOffset, MinBytes: 1, MaxBytes: 10e6,
		}),
	}
}

// Run loops reading responses and dispatches them to the right per-correlation
// channel.
//
// TODO: loop on g.reader.ReadMessage(ctx). For each message:
//   - quote.UnmarshalResponse it
//   - look up g.chans[r.CorrelationID] under the mutex
//   - if a channel is registered, send the response (non-blocking)
//   - exit cleanly on context cancel
func (g *Gatherer) Run(ctx context.Context) {
	panic("TODO: implement the dispatch loop described in the comment")
}

func (g *Gatherer) Subscribe(corr string, n int) chan quote.Response {
	ch := make(chan quote.Response, n)
	g.mu.Lock()
	g.chans[corr] = ch
	g.mu.Unlock()
	return ch
}

func (g *Gatherer) Unsubscribe(corr string) {
	g.mu.Lock()
	delete(g.chans, corr)
	g.mu.Unlock()
}

// Best returns the cheapest response collected before the deadline.
//
// TODO:
//   - Loop on a select with two cases: a response on ch, or a timer firing.
//   - Track the running minimum-price response.
//   - When the timer fires, return the best so far and ok=true,
//     or zero value and ok=false if nothing arrived.
func Best(ch <-chan quote.Response, deadline time.Duration) (quote.Response, bool) {
	panic("TODO: deadline-bounded min selection — see comment")
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	g := NewGatherer()
	defer g.reader.Close()
	go g.Run(ctx)
	time.Sleep(500 * time.Millisecond)

	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: quote.TopicReq, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	for i := 0; i < 5; i++ {
		corr := fmt.Sprintf("CORR-%d-%d", i, time.Now().UnixNano())
		ch := g.Subscribe(corr, 3)
		req := quote.Request{CorrelationID: corr, OrderID: fmt.Sprintf("ORD-%d", i), WeightKg: 1 + float64(i), Destination: "Berlin"}
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(corr), Value: quote.Marshal(req)}); err != nil {
			log.Fatalf("publish: %v", err)
		}
		best, ok := Best(ch, 2*time.Second)
		g.Unsubscribe(corr)
		if !ok {
			log.Printf("order %s — NO QUOTES IN TIME", req.OrderID)
		} else {
			log.Printf("order %s -> best=%s price=$%.2f eta=%dd", req.OrderID, best.Carrier, float64(best.PriceCents)/100, best.ETADays)
		}
	}
}

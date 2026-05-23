package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/eip-kafka-course/section12/internal/saga"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

// State machine per trip — kept in memory for this section. In production
// you persist the state to a compacted topic keyed by tripId so the
// orchestrator can recover.
type tripState struct {
	flightDone bool
	hotelDone  bool
	forceFail  string
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	Run(ctx)
}

func Run(ctx context.Context) {
	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	var mu sync.Mutex
	trips := map[string]*tripState{}

	emit := func(topic, key string, val any) {
		_ = w.WriteMessages(ctx, kafka.Message{Topic: topic, Key: []byte(key), Value: saga.Marshal(val)})
	}

	readers := map[string]*kafka.Reader{}
	for _, tp := range []string{saga.TopicRequested, saga.TopicFlightReserved, saga.TopicHotelReserved, saga.TopicCarReserved, saga.TopicCarFailed} {
		readers[tp] = kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{shared.Broker()}, Topic: tp, GroupID: "orchestrator-" + tp,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		defer readers[tp].Close()
	}

	consume := func(topic string, handle func([]byte)) {
		go func() {
			for {
				m, err := readers[topic].ReadMessage(ctx)
				if err != nil {
					return
				}
				handle(m.Value)
			}
		}()
	}

	consume(saga.TopicRequested, func(b []byte) {
		req, _ := saga.Unmarshal[saga.TripRequest](b)
		mu.Lock()
		trips[req.TripID] = &tripState{forceFail: req.ForceFail}
		mu.Unlock()
		log.Printf("[saga] trip %s requested (forceFail=%q)", req.TripID, req.ForceFail)
		emit(saga.TopicReserveFlight, req.TripID, saga.Reservation{TripID: req.TripID, ForceFail: req.ForceFail})
	})

	consume(saga.TopicFlightReserved, func(b []byte) {
		r, _ := saga.Unmarshal[saga.Reservation](b)
		mu.Lock()
		s := trips[r.TripID]
		if s != nil {
			s.flightDone = true
		}
		mu.Unlock()
		log.Printf("[saga] %s: flight reserved, requesting hotel", r.TripID)
		emit(saga.TopicReserveHotel, r.TripID, saga.Reservation{TripID: r.TripID, ForceFail: r.ForceFail})
	})

	consume(saga.TopicHotelReserved, func(b []byte) {
		r, _ := saga.Unmarshal[saga.Reservation](b)
		mu.Lock()
		s := trips[r.TripID]
		if s != nil {
			s.hotelDone = true
		}
		mu.Unlock()
		log.Printf("[saga] %s: hotel reserved, requesting car", r.TripID)
		emit(saga.TopicReserveCar, r.TripID, saga.Reservation{TripID: r.TripID, ForceFail: r.ForceFail})
	})

	consume(saga.TopicCarReserved, func(b []byte) {
		r, _ := saga.Unmarshal[saga.Reservation](b)
		log.Printf("[saga] %s: car reserved — TRIP CONFIRMED", r.TripID)
		emit(saga.TopicConfirmed, r.TripID, saga.Outcome{TripID: r.TripID})
		mu.Lock()
		delete(trips, r.TripID)
		mu.Unlock()
	})

	consume(saga.TopicCarFailed, func(b []byte) {
		o, _ := saga.Unmarshal[saga.Outcome](b)
		log.Printf("[saga] %s: car FAILED — compensating", o.TripID)
		mu.Lock()
		s := trips[o.TripID]
		mu.Unlock()
		if s != nil && s.hotelDone {
			emit(saga.TopicHotelCancelled, o.TripID, saga.Cancel{TripID: o.TripID, Reason: o.Reason})
		}
		if s != nil && s.flightDone {
			emit(saga.TopicFlightCancelled, o.TripID, saga.Cancel{TripID: o.TripID, Reason: o.Reason})
		}
		emit(saga.TopicAborted, o.TripID, saga.Outcome{TripID: o.TripID, Reason: o.Reason})
		mu.Lock()
		delete(trips, o.TripID)
		mu.Unlock()
	})

	<-ctx.Done()
}

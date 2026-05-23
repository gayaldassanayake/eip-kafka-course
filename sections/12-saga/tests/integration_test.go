package tests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eip-kafka-course/section12/internal/saga"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"
)

func TestSaga(t *testing.T) {
	broker := shared.Broker()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	topics := []string{saga.TopicRequested, saga.TopicReserveFlight, saga.TopicFlightReserved, saga.TopicFlightCancelled,
		saga.TopicReserveHotel, saga.TopicHotelReserved, saga.TopicHotelCancelled,
		saga.TopicReserveCar, saga.TopicCarReserved, saga.TopicCarFailed,
		saga.TopicConfirmed, saga.TopicAborted}
	for _, top := range topics {
		require.NoError(t, shared.EnsureTopic(ctx, broker, top, 1))
	}

	suffix := fmt.Sprintf("-%d", time.Now().UnixNano())

	// Bring up mock services + orchestrator inside the test for hermetic runs.
	startCarrierServices(ctx, t, suffix)
	startOrchestrator(ctx, t, suffix)

	// Watchers for outcomes.
	confirmed := make(chan saga.Outcome, 10)
	aborted := make(chan saga.Outcome, 10)
	hotelCancel := make(chan saga.Cancel, 10)
	flightCancel := make(chan saga.Cancel, 10)
	watch := func(topic string, ch chan<- saga.Outcome) {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: topic, GroupID: topic + "-watch" + suffix,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })
		go func() {
			for {
				m, err := r.ReadMessage(ctx)
				if err != nil {
					return
				}
				o, _ := saga.Unmarshal[saga.Outcome](m.Value)
				ch <- o
			}
		}()
	}
	watchCancel := func(topic string, ch chan<- saga.Cancel) {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: topic, GroupID: topic + "-watch" + suffix,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })
		go func() {
			for {
				m, err := r.ReadMessage(ctx)
				if err != nil {
					return
				}
				c, _ := saga.Unmarshal[saga.Cancel](m.Value)
				ch <- c
			}
		}()
	}
	watch(saga.TopicConfirmed, confirmed)
	watch(saga.TopicAborted, aborted)
	watchCancel(saga.TopicHotelCancelled, hotelCancel)
	watchCancel(saga.TopicFlightCancelled, flightCancel)

	time.Sleep(3 * time.Second) // allow groups to attach

	// Drive two trips.
	w := &kafka.Writer{Addr: kafka.TCP(broker), Topic: saga.TopicRequested, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()
	require.NoError(t, w.WriteMessages(ctx,
		kafka.Message{Key: []byte("TRIP-A"), Value: saga.Marshal(saga.TripRequest{TripID: "TRIP-A", City: "Berlin"})},
		kafka.Message{Key: []byte("TRIP-B"), Value: saga.Marshal(saga.TripRequest{TripID: "TRIP-B", City: "Tokyo", ForceFail: "car"})},
	))

	// Trip A confirms.
	require.Eventually(t, func() bool {
		select {
		case o := <-confirmed:
			return o.TripID == "TRIP-A"
		default:
			return false
		}
	}, 30*time.Second, 100*time.Millisecond)

	// Trip B aborts and yields cancellations.
	require.Eventually(t, func() bool {
		select {
		case o := <-aborted:
			return o.TripID == "TRIP-B"
		default:
			return false
		}
	}, 30*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		select {
		case c := <-hotelCancel:
			return c.TripID == "TRIP-B"
		default:
			return false
		}
	}, 10*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		select {
		case c := <-flightCancel:
			return c.TripID == "TRIP-B"
		default:
			return false
		}
	}, 10*time.Second, 100*time.Millisecond)
}

// --- in-test services ---

func startCarrierServices(ctx context.Context, t *testing.T, suffix string) {
	broker := shared.Broker()
	w := &kafka.Writer{Addr: kafka.TCP(broker), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	t.Cleanup(func() { _ = w.Close() })

	read := func(topic, group string) *kafka.Reader {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: topic, GroupID: group + suffix,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })
		return r
	}

	// flight service
	fr := read(saga.TopicReserveFlight, "flight-reserve")
	go func() {
		for {
			m, err := fr.ReadMessage(ctx)
			if err != nil {
				return
			}
			r, _ := saga.Unmarshal[saga.Reservation](m.Value)
			_ = w.WriteMessages(ctx, kafka.Message{Topic: saga.TopicFlightReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: "FL-" + r.TripID, ForceFail: r.ForceFail})})
		}
	}()

	hr := read(saga.TopicReserveHotel, "hotel-reserve")
	go func() {
		for {
			m, err := hr.ReadMessage(ctx)
			if err != nil {
				return
			}
			r, _ := saga.Unmarshal[saga.Reservation](m.Value)
			_ = w.WriteMessages(ctx, kafka.Message{Topic: saga.TopicHotelReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: "HT-" + r.TripID, ForceFail: r.ForceFail})})
		}
	}()

	cr := read(saga.TopicReserveCar, "car-reserve")
	go func() {
		for {
			m, err := cr.ReadMessage(ctx)
			if err != nil {
				return
			}
			r, _ := saga.Unmarshal[saga.Reservation](m.Value)
			if r.ForceFail == "car" {
				_ = w.WriteMessages(ctx, kafka.Message{Topic: saga.TopicCarFailed, Key: []byte(r.TripID), Value: saga.Marshal(saga.Outcome{TripID: r.TripID, Reason: "no cars"})})
				continue
			}
			_ = w.WriteMessages(ctx, kafka.Message{Topic: saga.TopicCarReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: "CR-" + r.TripID})})
		}
	}()
}

func startOrchestrator(ctx context.Context, t *testing.T, suffix string) {
	broker := shared.Broker()
	w := &kafka.Writer{Addr: kafka.TCP(broker), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	t.Cleanup(func() { _ = w.Close() })

	read := func(topic, group string) *kafka.Reader {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers: []string{broker}, Topic: topic, GroupID: group + suffix,
			StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
		})
		t.Cleanup(func() { _ = r.Close() })
		return r
	}

	var (
		mu    sync.Mutex
		trips = map[string]*struct{ flight, hotel bool }{}
	)

	emit := func(topic, key string, val any) {
		_ = w.WriteMessages(ctx, kafka.Message{Topic: topic, Key: []byte(key), Value: saga.Marshal(val)})
	}

	go func() {
		r := read(saga.TopicRequested, "orch-req")
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			req, _ := saga.Unmarshal[saga.TripRequest](m.Value)
			mu.Lock()
			trips[req.TripID] = &struct{ flight, hotel bool }{}
			mu.Unlock()
			emit(saga.TopicReserveFlight, req.TripID, saga.Reservation{TripID: req.TripID, ForceFail: req.ForceFail})
		}
	}()
	go func() {
		r := read(saga.TopicFlightReserved, "orch-fr")
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			rv, _ := saga.Unmarshal[saga.Reservation](m.Value)
			mu.Lock()
			if s := trips[rv.TripID]; s != nil {
				s.flight = true
			}
			mu.Unlock()
			emit(saga.TopicReserveHotel, rv.TripID, saga.Reservation{TripID: rv.TripID, ForceFail: rv.ForceFail})
		}
	}()
	go func() {
		r := read(saga.TopicHotelReserved, "orch-hr")
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			rv, _ := saga.Unmarshal[saga.Reservation](m.Value)
			mu.Lock()
			if s := trips[rv.TripID]; s != nil {
				s.hotel = true
			}
			mu.Unlock()
			emit(saga.TopicReserveCar, rv.TripID, saga.Reservation{TripID: rv.TripID, ForceFail: rv.ForceFail})
		}
	}()
	go func() {
		r := read(saga.TopicCarReserved, "orch-cr")
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			rv, _ := saga.Unmarshal[saga.Reservation](m.Value)
			emit(saga.TopicConfirmed, rv.TripID, saga.Outcome{TripID: rv.TripID})
		}
	}()
	go func() {
		r := read(saga.TopicCarFailed, "orch-cf")
		for {
			m, err := r.ReadMessage(ctx)
			if err != nil {
				return
			}
			o, _ := saga.Unmarshal[saga.Outcome](m.Value)
			mu.Lock()
			s := trips[o.TripID]
			mu.Unlock()
			if s != nil && s.hotel {
				emit(saga.TopicHotelCancelled, o.TripID, saga.Cancel{TripID: o.TripID, Reason: o.Reason})
			}
			if s != nil && s.flight {
				emit(saga.TopicFlightCancelled, o.TripID, saga.Cancel{TripID: o.TripID, Reason: o.Reason})
			}
			emit(saga.TopicAborted, o.TripID, saga.Outcome{TripID: o.TripID, Reason: o.Reason})
		}
	}()
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section12/internal/saga"
	"github.com/eip-kafka-course/shared"
	"github.com/segmentio/kafka-go"
)

func main() {
	which := flag.String("svc", "flight", "flight | hotel | car")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	switch *which {
	case "flight":
		runFlight(ctx)
	case "hotel":
		runHotel(ctx)
	case "car":
		runCar(ctx)
	default:
		log.Fatalf("unknown service %q", *which)
	}
}

func runFlight(ctx context.Context) {
	reserve := newReader(saga.TopicReserveFlight, "flight-reserve")
	cancelR := newReader(saga.TopicFlightCancelled, "flight-cancel")
	out := newWriter()
	defer out.Close()

	go forward(ctx, cancelR, "flight", func(c saga.Cancel) {
		log.Printf("[flight] cancelled %s reason=%s", c.TripID, c.Reason)
	})

	for {
		m, err := reserve.ReadMessage(ctx)
		if err != nil {
			return
		}
		r, _ := saga.Unmarshal[saga.Reservation](m.Value)
		log.Printf("[flight] reserved %s", r.TripID)
		_ = out.WriteMessages(ctx, kafka.Message{Topic: saga.TopicFlightReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: fmt.Sprintf("FL-%s", r.TripID), ForceFail: r.ForceFail})})
	}
}

func runHotel(ctx context.Context) {
	reserve := newReader(saga.TopicReserveHotel, "hotel-reserve")
	cancelR := newReader(saga.TopicHotelCancelled, "hotel-cancel")
	out := newWriter()
	defer out.Close()

	go forward(ctx, cancelR, "hotel", func(c saga.Cancel) {
		log.Printf("[hotel] cancelled %s reason=%s", c.TripID, c.Reason)
	})

	for {
		m, err := reserve.ReadMessage(ctx)
		if err != nil {
			return
		}
		r, _ := saga.Unmarshal[saga.Reservation](m.Value)
		log.Printf("[hotel] reserved %s", r.TripID)
		_ = out.WriteMessages(ctx, kafka.Message{Topic: saga.TopicHotelReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: fmt.Sprintf("HT-%s", r.TripID), ForceFail: r.ForceFail})})
	}
}

func runCar(ctx context.Context) {
	reserve := newReader(saga.TopicReserveCar, "car-reserve")
	out := newWriter()
	defer out.Close()
	for {
		m, err := reserve.ReadMessage(ctx)
		if err != nil {
			return
		}
		r, _ := saga.Unmarshal[saga.Reservation](m.Value)
		if r.ForceFail == "car" {
			log.Printf("[car] FAILED %s", r.TripID)
			_ = out.WriteMessages(ctx, kafka.Message{Topic: saga.TopicCarFailed, Key: []byte(r.TripID), Value: saga.Marshal(saga.Outcome{TripID: r.TripID, Reason: "no cars available"})})
			continue
		}
		log.Printf("[car] reserved %s", r.TripID)
		_ = out.WriteMessages(ctx, kafka.Message{Topic: saga.TopicCarReserved, Key: []byte(r.TripID), Value: saga.Marshal(saga.Reservation{TripID: r.TripID, ResID: fmt.Sprintf("CR-%s", r.TripID)})})
	}
}

func newReader(topic, group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{shared.Broker()}, Topic: topic, GroupID: group,
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 10e6,
	})
}

func newWriter() *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
}

func forward(ctx context.Context, r *kafka.Reader, label string, h func(saga.Cancel)) {
	defer r.Close()
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			return
		}
		c, err := saga.Unmarshal[saga.Cancel](m.Value)
		if err != nil {
			continue
		}
		h(c)
	}
}

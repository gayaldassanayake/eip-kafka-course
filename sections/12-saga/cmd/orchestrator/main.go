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

// Per-trip state, kept in memory for this section. Production sagas persist
// state to a compacted topic keyed by tripId so the orchestrator can recover.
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

// Run drives the saga state machine.
//
// TODO:
//   1. Build a single *kafka.Writer (Topic empty — set on each Message).
//   2. Start consumers on each of these topics with unique group IDs:
//        saga.TopicRequested      → start the saga: store state, emit ReserveFlight
//        saga.TopicFlightReserved → mark flight done, emit ReserveHotel
//        saga.TopicHotelReserved  → mark hotel done, emit ReserveCar
//        saga.TopicCarReserved    → emit Confirmed, drop the state
//        saga.TopicCarFailed      → COMPENSATE: if hotelDone emit HotelCancelled,
//                                   if flightDone emit FlightCancelled, then
//                                   emit Aborted; drop the state.
//   3. The compensation order matters — undo in reverse.
//   4. All state mutations need a mutex.
//
// Each emit is `w.WriteMessages(ctx, kafka.Message{Topic: ..., Key: ..., Value: ...})`.
func Run(ctx context.Context) {
	var (
		mu    sync.Mutex
		trips = map[string]*tripState{}
	)
	_, _ = mu, trips
	log.Println("[orchestrator] not implemented yet — see TODO in cmd/orchestrator/main.go")
	_, _, _ = shared.Broker(), saga.TopicRequested, kafka.Hash{}
	panic("TODO: implement the orchestration state machine described above")
}

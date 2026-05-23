package saga

import "encoding/json"

const (
	TopicRequested       = "trip-requested"
	TopicReserveFlight   = "reserve-flight"
	TopicFlightReserved  = "flight-reserved"
	TopicFlightCancelled = "flight-cancelled"
	TopicReserveHotel    = "reserve-hotel"
	TopicHotelReserved   = "hotel-reserved"
	TopicHotelCancelled  = "hotel-cancelled"
	TopicReserveCar      = "reserve-car"
	TopicCarReserved     = "car-reserved"
	TopicCarFailed       = "car-failed"
	TopicConfirmed       = "trip-confirmed"
	TopicAborted         = "trip-aborted"
)

type TripRequest struct {
	TripID   string `json:"tripId"`
	UserID   string `json:"userId"`
	City     string `json:"city"`
	ForceFail string `json:"forceFail,omitempty"` // "car" → car service will reject (for testing)
}

type Reservation struct {
	TripID    string `json:"tripId"`
	ResID     string `json:"resId"`
	ForceFail string `json:"forceFail,omitempty"` // carried through so services can check it
}

type Cancel struct {
	TripID string `json:"tripId"`
	ResID  string `json:"resId"`
	Reason string `json:"reason"`
}

type Outcome struct {
	TripID string `json:"tripId"`
	Reason string `json:"reason,omitempty"`
}

func Marshal(v any) []byte { b, _ := json.Marshal(v); return b }

func Unmarshal[T any](b []byte) (T, error) {
	var v T
	err := json.Unmarshal(b, &v)
	return v, err
}

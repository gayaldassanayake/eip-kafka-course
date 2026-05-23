package routing

import (
	"encoding/json"
)

const (
	TopicIn   = "orders-canonical"
	TopicUS   = "orders-us"
	TopicEU   = "orders-eu"
	TopicAPAC = "orders-apac"
)

type Order struct {
	OrderID string  `json:"orderId"`
	Region  string  `json:"region"` // "US", "EU", "APAC"
	Amount  float64 `json:"amount"`
}

func (o Order) Marshal() ([]byte, error) { return json.Marshal(o) }
func Unmarshal(b []byte) (Order, error) {
	var o Order
	err := json.Unmarshal(b, &o)
	return o, err
}

// Route picks the destination topic for an order.
//
// TODO: switch on the upper-cased Region. Return the matching topic name
// (TopicUS / TopicEU / TopicAPAC). For an unrecognized region, return a
// non-nil error so the caller can decide whether to DLQ it. Centralizing this
// decision in one place is the whole point of the Content-Based Router pattern.
func Route(o Order) (string, error) {
	panic("TODO: switch on o.Region (case-insensitive) -> return topic name or error")
}

package filter

import (
	"encoding/json"
)

const (
	TopicIn  = "orders-all"
	TopicOut = "orders-clean"
)

type Order struct {
	OrderID string  `json:"orderId"`
	Email   string  `json:"email"`
	Amount  float64 `json:"amount"`
}

func (o Order) Marshal() ([]byte, error) { return json.Marshal(o) }
func Unmarshal(b []byte) (Order, error) {
	var o Order
	err := json.Unmarshal(b, &o)
	return o, err
}

// KeepOrder is true when the order should pass through, false when filtered.
//
// TODO:
//   - Drop orders whose Email ends with "@test.example" (case insensitive)
//   - Drop orders with Amount < 1.00
//   - Keep everything else
//
// Centralizing this predicate in one function is the whole point. Every
// downstream gets clean data without each one re-implementing the rules.
func KeepOrder(o Order) bool {
	panic("TODO: return false for test emails and sub-$1 orders, true otherwise")
}

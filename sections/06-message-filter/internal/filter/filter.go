package filter

import (
	"encoding/json"
	"strings"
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

// KeepOrder is true when the order should pass through, false when it should
// be filtered out. Centralizing this predicate is the whole point.
func KeepOrder(o Order) bool {
	if strings.HasSuffix(strings.ToLower(o.Email), "@test.example") {
		return false
	}
	if o.Amount < 1.00 {
		return false
	}
	return true
}

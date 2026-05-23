package orders

import (
	"encoding/json"
	"fmt"
)

type Order struct {
	OrderID  string  `json:"orderId"`
	UserID   string  `json:"userId"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
	Event    string  `json:"event"` // "placed", "paid", "shipped" — used to demonstrate per-order ordering
	Seq      int     `json:"seq"`
}

func (o Order) Marshal() ([]byte, error) { return json.Marshal(o) }

func Unmarshal(b []byte) (Order, error) {
	var o Order
	if err := json.Unmarshal(b, &o); err != nil {
		return Order{}, fmt.Errorf("unmarshal order: %w", err)
	}
	return o, nil
}

// PartitionKey returns the bytes Kafka uses to assign this order's events to a
// partition. Returning OrderID guarantees that all events for one order go to
// the same partition and therefore are read in publish order.
func (o Order) PartitionKey() []byte {
	return []byte(o.OrderID)
}

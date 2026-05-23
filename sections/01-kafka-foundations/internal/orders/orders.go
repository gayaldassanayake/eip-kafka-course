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
	Event    string  `json:"event"`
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
// partition. The whole point of section 01 is per-key ordering — all events
// for one orderId must end up on the same partition.
//
// TODO: return a byte slice derived from the OrderID so the producer's hash
// balancer routes all events for one order to the same partition.
func (o Order) PartitionKey() []byte {
	panic("TODO: implement PartitionKey — return []byte derived from o.OrderID")
}

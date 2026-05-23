package routing

import (
	"encoding/json"
	"fmt"
	"strings"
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

// Route picks the destination topic for an order. Returns an error for
// regions we haven't onboarded yet so the caller can DLQ them.
func Route(o Order) (string, error) {
	switch strings.ToUpper(o.Region) {
	case "US":
		return TopicUS, nil
	case "EU":
		return TopicEU, nil
	case "APAC":
		return TopicAPAC, nil
	default:
		return "", fmt.Errorf("unknown region %q for order %s", o.Region, o.OrderID)
	}
}

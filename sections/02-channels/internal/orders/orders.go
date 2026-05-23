package orders

import "encoding/json"

type Order struct {
	OrderID string  `json:"orderId"`
	UserID  string  `json:"userId"`
	Amount  float64 `json:"amount"`
	Email   string  `json:"email"`
}

func (o Order) Marshal() ([]byte, error) { return json.Marshal(o) }

func Unmarshal(b []byte) (Order, error) {
	var o Order
	err := json.Unmarshal(b, &o)
	return o, err
}

func (o Order) Key() []byte { return []byte(o.OrderID) }

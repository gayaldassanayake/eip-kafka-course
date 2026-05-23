package orders

import "encoding/json"

const (
	TopicOrders   = "order-placed"
	TopicTasks    = "pick-tasks"
	TopicConfirms = "pick-confirmed"
	TopicReady    = "order-ready-to-ship"
)

type LineItem struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type Order struct {
	OrderID string     `json:"orderId"`
	Lines   []LineItem `json:"lines"`
}

type PickTask struct {
	TaskID  string `json:"taskId"`
	OrderID string `json:"orderId"`
	SKU     string `json:"sku"`
	Qty     int    `json:"qty"`
	Index   int    `json:"index"` // 0..len(Lines)-1
	Total   int    `json:"total"` // == len(Lines), redundant but useful for aggregator timeout decisions
}

type PickConfirmed struct {
	TaskID  string `json:"taskId"`
	OrderID string `json:"orderId"`
	Total   int    `json:"total"`
}

type OrderReady struct {
	OrderID     string `json:"orderId"`
	PickedLines int    `json:"pickedLines"`
}

func MustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func Unmarshal[T any](b []byte) (T, error) {
	var v T
	err := json.Unmarshal(b, &v)
	return v, err
}

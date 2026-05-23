package quote

import "encoding/json"

const (
	TopicReq = "quote-requests"
	TopicRes = "quote-responses"
)

type Request struct {
	CorrelationID string  `json:"correlationId"`
	OrderID       string  `json:"orderId"`
	WeightKg      float64 `json:"weightKg"`
	Destination   string  `json:"destination"`
}

type Response struct {
	CorrelationID string  `json:"correlationId"`
	Carrier       string  `json:"carrier"`
	PriceCents    int     `json:"priceCents"`
	ETADays       int     `json:"etaDays"`
}

func Marshal(v any) []byte { b, _ := json.Marshal(v); return b }

func UnmarshalRequest(b []byte) (Request, error)   { var v Request; return v, json.Unmarshal(b, &v) }
func UnmarshalResponse(b []byte) (Response, error) { var v Response; return v, json.Unmarshal(b, &v) }

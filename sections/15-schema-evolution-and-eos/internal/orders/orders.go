package orders

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

const (
	TopicIn  = "order-placed"
	TopicOut = "order-enriched"
)

type Order struct {
	OrderID  string  `json:"orderId"`
	UserID   string  `json:"userId"`
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency,omitempty"`
}

func Marshal(o Order) []byte { b, _ := json.Marshal(o); return b }

// LoadValidator compiles a JSON Schema file (v1 or v2).
func LoadValidator(path string) (*jsonschema.Schema, error) {
	c := jsonschema.NewCompiler()
	if err := c.AddResource(path, openFile(path)); err != nil {
		return nil, err
	}
	return c.Compile(path)
}

func openFile(path string) *bytes.Reader {
	b, err := readFile(path)
	if err != nil {
		panic(err)
	}
	return bytes.NewReader(b)
}

// Validate runs the compiled schema against a raw JSON payload.
func Validate(s *jsonschema.Schema, payload []byte) error {
	var v any
	if err := json.Unmarshal(payload, &v); err != nil {
		return fmt.Errorf("json: %w", err)
	}
	return s.Validate(v)
}

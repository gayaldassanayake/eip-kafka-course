package translator

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strings"
)

const (
	TopicSource = "partner-orders-xml"
	TopicDest   = "orders-canonical"
)

// PartnerOrder is the partner's wire format.
//
//	<order id="P-123">
//	  <buyer email="x@y" name="X Y"/>
//	  <total currency="USD">19.99</total>
//	</order>
type PartnerOrder struct {
	XMLName xml.Name `xml:"order"`
	ID      string   `xml:"id,attr"`
	Buyer   struct {
		Email string `xml:"email,attr"`
		Name  string `xml:"name,attr"`
	} `xml:"buyer"`
	Total struct {
		Currency string  `xml:"currency,attr"`
		Amount   float64 `xml:",chardata"`
	} `xml:"total"`
}

// CanonicalOrder is what every downstream service consumes.
type CanonicalOrder struct {
	OrderID   string  `json:"orderId"`
	Email     string  `json:"email"`
	BuyerName string  `json:"buyerName"`
	Currency  string  `json:"currency"`
	Amount    float64 `json:"amount"`
}

// TranslateXML parses the partner XML payload and emits the canonical JSON
// representation. Adjust field mapping here if the partner's schema changes —
// that's the whole point of this pattern.
func TranslateXML(in []byte) ([]byte, error) {
	var p PartnerOrder
	if err := xml.Unmarshal(in, &p); err != nil {
		return nil, fmt.Errorf("parse partner xml: %w", err)
	}
	if p.ID == "" {
		return nil, fmt.Errorf("missing order id")
	}
	c := CanonicalOrder{
		OrderID:   strings.TrimPrefix(p.ID, "P-"),
		Email:     p.Buyer.Email,
		BuyerName: p.Buyer.Name,
		Currency:  p.Total.Currency,
		Amount:    p.Total.Amount,
	}
	return json.Marshal(c)
}

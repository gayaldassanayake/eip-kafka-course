package translator

import (
	"encoding/json"
	"encoding/xml"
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
// representation.
//
// TODO:
//   1. xml.Unmarshal the input into a PartnerOrder.
//   2. Reject empty IDs with an error.
//   3. Build a CanonicalOrder. The canonical OrderID drops the "P-" prefix from
//      the partner ID. Copy buyer email, name, currency, amount.
//   4. json.Marshal the canonical order and return.
//
// Adjust field mapping here if the partner's schema changes — that's the whole
// point of the pattern.
func TranslateXML(in []byte) ([]byte, error) {
	panic("TODO: parse PartnerOrder XML, map to CanonicalOrder, return JSON bytes")
}

// helper kept to satisfy imports if the student uses json directly.
var _ = json.Marshal

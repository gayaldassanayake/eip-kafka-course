package payments

import (
	"context"
	"encoding/json"
	"os"

	"github.com/jackc/pgx/v5"
)

const (
	Topic    = "payments"
	DLQTopic = "payments-dlq"
)

type Event struct {
	EventID   string  `json:"eventId"`
	OrderID   string  `json:"orderId"`
	UserID    string  `json:"userId"`
	Amount    float64 `json:"amount"`
	Retry     int     `json:"retry,omitempty"`
	LastError string  `json:"lastError,omitempty"`
}

func Marshal(v any) []byte { b, _ := json.Marshal(v); return b }

func Unmarshal(b []byte) (Event, error) {
	var e Event
	err := json.Unmarshal(b, &e)
	return e, err
}

func DSN() string {
	if v := os.Getenv("POSTGRES_DSN"); v != "" {
		return v
	}
	return "postgres://eip:eip@localhost:5432/eip?sslmode=disable"
}

const Schema = `
CREATE TABLE IF NOT EXISTS idempotency (
  event_id TEXT PRIMARY KEY,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS payments (
  order_id TEXT PRIMARY KEY,
  amount NUMERIC NOT NULL,
  charged_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
`

func Init(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, Schema)
	return err
}

// ChargeIdempotent inserts the idempotency row and the payment row in one
// transaction.
//
// TODO:
//   1. BEGIN transaction
//   2. INSERT INTO idempotency(event_id) VALUES ($1) with e.EventID
//      - If you get a unique-violation (pgconn.PgError code "23505"),
//        the event was processed before: return (true, nil) — that's the
//        whole point of idempotency.
//   3. INSERT INTO payments(order_id, amount) VALUES ($1, $2) with
//      ON CONFLICT (order_id) DO NOTHING so a retry that gets past the
//      idempotency check doesn't violate the primary key.
//   4. COMMIT and return (false, nil)
//
// Returning (alreadyProcessed, error) lets the caller log + ack accordingly.
func ChargeIdempotent(ctx context.Context, conn *pgx.Conn, e Event) (alreadyProcessed bool, err error) {
	panic("TODO: implement per the comment block — transactional idempotent insert")
}

func CountPayments(ctx context.Context, conn *pgx.Conn) (int, error) {
	var n int
	err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM payments`).Scan(&n)
	return n, err
}

func CountForOrder(ctx context.Context, conn *pgx.Conn, orderID string) (int, error) {
	var n int
	err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM payments WHERE order_id=$1`, orderID).Scan(&n)
	return n, err
}

package payments

import (
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

// Schema is the migration applied by Init. Two tables:
//   - idempotency: a row marks "this eventId has been processed"
//   - payments: the real business outcome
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
// transaction. If the idempotency row already exists, the insert fails with a
// unique violation — we treat that as success ("already processed").
func ChargeIdempotent(ctx context.Context, conn *pgx.Conn, e Event) (alreadyProcessed bool, err error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `INSERT INTO idempotency(event_id) VALUES ($1)`, e.EventID); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
			return true, nil
		}
		return false, err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO payments(order_id, amount) VALUES ($1, $2)
		 ON CONFLICT (order_id) DO NOTHING`, e.OrderID, e.Amount); err != nil {
		return false, err
	}
	return false, tx.Commit(ctx)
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

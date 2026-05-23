package outbox

import (
	"context"
	"encoding/json"
	"os"

	"github.com/jackc/pgx/v5"
)

const Topic = "order-placed"

type OrderEvent struct {
	OrderID string  `json:"orderId"`
	UserID  string  `json:"userId"`
	Amount  float64 `json:"amount"`
}

func DSN() string {
	if v := os.Getenv("POSTGRES_DSN"); v != "" {
		return v
	}
	return "postgres://eip:eip@localhost:5432/eip?sslmode=disable"
}

const Schema = `
CREATE TABLE IF NOT EXISTS orders (
  order_id TEXT PRIMARY KEY,
  user_id  TEXT NOT NULL,
  amount   NUMERIC NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
  id BIGSERIAL PRIMARY KEY,
  topic TEXT NOT NULL,
  key   BYTEA,
  payload BYTEA NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  delivered_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox(delivered_at) WHERE delivered_at IS NULL;
`

func Init(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, Schema)
	return err
}

// PlaceOrder writes to the orders table AND the outbox in a SINGLE transaction.
// That atomicity is the entire reason this pattern exists.
//
// TODO:
//   1. BEGIN tx
//   2. INSERT INTO orders(order_id, user_id, amount) VALUES ($1, $2, $3)
//   3. json.Marshal the OrderEvent and
//      INSERT INTO outbox(topic, key, payload) VALUES (Topic, []byte(orderId), payload)
//   4. COMMIT
//
// If anything in steps 2-3 fails, the rollback unwinds both writes. Compare
// this to the broken "write DB then publish Kafka" sequence in the README.
func PlaceOrder(ctx context.Context, conn *pgx.Conn, o OrderEvent) error {
	panic("TODO: atomic insert of orders + outbox per the comment")
}

type PendingRow struct {
	ID      int64
	Topic   string
	Key     []byte
	Payload []byte
}

// Pending returns up to `limit` undelivered outbox rows.
//
// TODO: SELECT id, topic, key, payload FROM outbox
//   WHERE delivered_at IS NULL
//   ORDER BY id
//   LIMIT $1
//   FOR UPDATE SKIP LOCKED
//
// The SKIP LOCKED is what lets you run multiple relay instances without them
// double-publishing the same row.
func Pending(ctx context.Context, conn *pgx.Conn, limit int) ([]PendingRow, error) {
	panic("TODO: SELECT undelivered rows with FOR UPDATE SKIP LOCKED")
}

// MarkDelivered stamps an outbox row so the relay won't republish it.
//
// TODO: UPDATE outbox SET delivered_at = now() WHERE id = $1
func MarkDelivered(ctx context.Context, conn *pgx.Conn, id int64) error {
	panic("TODO: UPDATE outbox SET delivered_at = now() WHERE id = $1")
}

func CountUndelivered(ctx context.Context, conn *pgx.Conn) (int, error) {
	var n int
	err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE delivered_at IS NULL`).Scan(&n)
	return n, err
}

// silence unused-import lint if the student doesn't immediately reach for json
var _ = json.Marshal

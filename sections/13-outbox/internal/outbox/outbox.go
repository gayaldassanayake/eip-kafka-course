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

// PlaceOrder writes to the orders table AND the outbox in a single transaction.
// Atomic w.r.t. both — that's the whole point of the pattern.
func PlaceOrder(ctx context.Context, conn *pgx.Conn, o OrderEvent) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `INSERT INTO orders(order_id, user_id, amount) VALUES ($1, $2, $3)`, o.OrderID, o.UserID, o.Amount); err != nil {
		return err
	}
	payload, _ := json.Marshal(o)
	if _, err := tx.Exec(ctx, `INSERT INTO outbox(topic, key, payload) VALUES ($1, $2, $3)`, Topic, []byte(o.OrderID), payload); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type PendingRow struct {
	ID      int64
	Topic   string
	Key     []byte
	Payload []byte
}

// Pending returns up to `limit` undelivered rows, using SKIP LOCKED so two
// relays don't republish the same row.
func Pending(ctx context.Context, conn *pgx.Conn, limit int) ([]PendingRow, error) {
	rows, err := conn.Query(ctx,
		`SELECT id, topic, key, payload FROM outbox
		 WHERE delivered_at IS NULL
		 ORDER BY id
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PendingRow
	for rows.Next() {
		var r PendingRow
		if err := rows.Scan(&r.ID, &r.Topic, &r.Key, &r.Payload); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func MarkDelivered(ctx context.Context, conn *pgx.Conn, id int64) error {
	_, err := conn.Exec(ctx, `UPDATE outbox SET delivered_at = now() WHERE id = $1`, id)
	return err
}

func CountUndelivered(ctx context.Context, conn *pgx.Conn) (int, error) {
	var n int
	err := conn.QueryRow(ctx, `SELECT COUNT(*) FROM outbox WHERE delivered_at IS NULL`).Scan(&n)
	return n, err
}

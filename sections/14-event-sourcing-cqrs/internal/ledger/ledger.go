package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/jackc/pgx/v5"
)

const Topic = "ledger"

type Event struct {
	EventID   string  `json:"eventId"`
	AccountID string  `json:"accountId"`
	Kind      string  `json:"kind"` // "deposited" | "withdrawn"
	AmountCt  int64   `json:"amountCt"`
}

func (e Event) Marshal() ([]byte, error) { return json.Marshal(e) }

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
CREATE TABLE IF NOT EXISTS balances (
  account_id TEXT PRIMARY KEY,
  balance_ct BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS projector_offsets (
  partition INT PRIMARY KEY,
  last_offset BIGINT NOT NULL
);
`

func Init(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, Schema)
	return err
}

// Apply mutates the read model for one event. Idempotent at the partition+offset
// level: we record the offset we've consumed and only apply events past it.
func Apply(ctx context.Context, conn *pgx.Conn, e Event, partition int, offset int64) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// Skip if we've already applied this offset.
	var last int64
	err = tx.QueryRow(ctx, `SELECT last_offset FROM projector_offsets WHERE partition=$1`, partition).Scan(&last)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err == nil && offset <= last {
		return tx.Commit(ctx)
	}

	delta := e.AmountCt
	if e.Kind == "withdrawn" {
		delta = -delta
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO balances(account_id, balance_ct) VALUES ($1, $2)
		 ON CONFLICT (account_id) DO UPDATE SET balance_ct = balances.balance_ct + EXCLUDED.balance_ct`,
		e.AccountID, delta); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO projector_offsets(partition, last_offset) VALUES ($1, $2)
		 ON CONFLICT (partition) DO UPDATE SET last_offset = EXCLUDED.last_offset`,
		partition, offset); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func Balance(ctx context.Context, conn *pgx.Conn, accountID string) (int64, error) {
	var bal int64
	err := conn.QueryRow(ctx, `SELECT balance_ct FROM balances WHERE account_id=$1`, accountID).Scan(&bal)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return bal, err
}

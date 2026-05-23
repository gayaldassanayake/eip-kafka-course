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
	EventID   string `json:"eventId"`
	AccountID string `json:"accountId"`
	Kind      string `json:"kind"` // "deposited" | "withdrawn"
	AmountCt  int64  `json:"amountCt"`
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

// Apply mutates the read model for one event. Must be idempotent at the
// (partition, offset) level so a re-run of the projector produces the same
// final state.
//
// TODO:
//   1. BEGIN tx
//   2. SELECT last_offset FROM projector_offsets WHERE partition=$1
//      - if no row, treat as -1
//      - if offset <= last_offset, COMMIT and return (already applied)
//   3. Compute delta:
//        e.Kind == "deposited"  -> +e.AmountCt
//        e.Kind == "withdrawn"  -> -e.AmountCt
//   4. UPSERT balances: INSERT ... ON CONFLICT(account_id) DO UPDATE SET balance_ct = balance_ct + delta
//   5. UPSERT projector_offsets: INSERT ... ON CONFLICT(partition) DO UPDATE SET last_offset = excluded.last_offset
//   6. COMMIT
func Apply(ctx context.Context, conn *pgx.Conn, e Event, partition int, offset int64) error {
	panic("TODO: implement idempotent Apply per the comment block")
}

func Balance(ctx context.Context, conn *pgx.Conn, accountID string) (int64, error) {
	var bal int64
	err := conn.QueryRow(ctx, `SELECT balance_ct FROM balances WHERE account_id=$1`, accountID).Scan(&bal)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return bal, err
}

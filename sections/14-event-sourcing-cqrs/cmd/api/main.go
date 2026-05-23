package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/eip-kafka-course/section14/internal/ledger"
	"github.com/eip-kafka-course/shared"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

type cmd struct {
	AccountID string `json:"accountId"`
	AmountCt  int64  `json:"amountCt"`
}

func main() {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, ledger.DSN())
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)

	w := &kafka.Writer{Addr: kafka.TCP(shared.Broker()), Topic: ledger.Topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll}
	defer w.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/deposit", makeCmdHandler(w, "deposited"))
	mux.HandleFunc("/withdraw", makeCmdHandler(w, "withdrawn"))
	mux.HandleFunc("/balance/", func(rw http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/balance/")
		b, err := ledger.Balance(r.Context(), conn, id)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(rw).Encode(map[string]any{"accountId": id, "balanceCt": b})
	})

	log.Println("[api] listening :8082")
	if err := http.ListenAndServe(":8082", mux); err != nil {
		log.Fatal(err)
	}
}

func makeCmdHandler(w *kafka.Writer, kind string) http.HandlerFunc {
	return func(rw http.ResponseWriter, r *http.Request) {
		var c cmd
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		e := ledger.Event{
			EventID:   fmt.Sprintf("EVT-%d", time.Now().UnixNano()),
			AccountID: c.AccountID, Kind: kind, AmountCt: c.AmountCt,
		}
		body, _ := e.Marshal()
		if err := w.WriteMessages(r.Context(), kafka.Message{Key: []byte(e.AccountID), Value: body}); err != nil {
			http.Error(rw, err.Error(), http.StatusInternalServerError)
			return
		}
		rw.WriteHeader(http.StatusAccepted)
	}
}

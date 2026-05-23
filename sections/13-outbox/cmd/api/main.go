package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"

	"github.com/eip-kafka-course/section13/internal/outbox"
	"github.com/jackc/pgx/v5"
)

func main() {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, outbox.DSN())
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)
	if err := outbox.Init(ctx, conn); err != nil {
		log.Fatalf("init: %v", err)
	}

	http.HandleFunc("/orders", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var o outbox.OrderEvent
		if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := outbox.PlaceOrder(r.Context(), conn, o); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"status":"queued"}`))
	})

	log.Println("[api] listening :8081")
	if err := http.ListenAndServe(":8081", nil); err != nil {
		log.Fatal(err)
	}
}

package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/eip-kafka-course/section02/internal/orders"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	r := orders.NewReader("analytics", "order-placed")
	defer r.Close()

	log.Println("[analytics] running (independent group — sees every order)...")
	_ = orders.RunConsumer(ctx, r, "analytics", func(o orders.Order) {
		log.Printf("[analytics] recorded %s $%.2f", o.OrderID, o.Amount)
	})
}

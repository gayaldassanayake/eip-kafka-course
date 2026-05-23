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

	r := orders.NewReader("warehouse", "order-placed")
	defer r.Close()

	log.Println("[warehouse] running (P2P semantics within group)...")
	_ = orders.RunConsumer(ctx, r, "warehouse", func(o orders.Order) {
		log.Printf("[warehouse] picking %s for %s ($%.2f)", o.OrderID, o.UserID, o.Amount)
	})
}

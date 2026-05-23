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

	r := orders.NewReader("email", "order-placed")
	defer r.Close()

	log.Println("[email] running (independent group — sees every order)...")
	_ = orders.RunConsumer(ctx, r, "email", func(o orders.Order) {
		log.Printf("[email] -> %s: thanks for order %s", o.Email, o.OrderID)
	})
}

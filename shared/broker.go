// Package shared holds tiny helpers reused by every section.
package shared

import "os"

// Broker returns the Kafka bootstrap address. Defaults to the local
// docker-compose broker; override with KAFKA_BROKER for CI or alternate setups.
func Broker() string {
	if b := os.Getenv("KAFKA_BROKER"); b != "" {
		return b
	}
	return "localhost:9092"
}

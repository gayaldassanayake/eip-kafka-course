package orders

import (
	"context"

	"github.com/segmentio/kafka-go"
)

// NewReader returns a consumer-group reader.
//
// The whole point of section 02: two consumers built with the SAME group share
// the load (Point-to-Point semantics); consumers in DIFFERENT groups each see
// every message (Publish-Subscribe semantics).
//
// TODO:
//   - kafka.NewReader, Brokers from shared.Broker()
//   - Topic from the `topic` parameter
//   - GroupID from the `group` parameter
//   - StartOffset = kafka.FirstOffset so a freshly-created group replays history
func NewReader(group, topic string) *kafka.Reader {
	panic("TODO: build *kafka.Reader using kafka.NewReader and the config above")
}

// RunConsumer reads orders and calls handle for each. Stops on ctx.Done.
//
// TODO: loop on r.ReadMessage(ctx). For each message, Unmarshal and call handle.
// On ctx canceled/deadline, return nil.
func RunConsumer(ctx context.Context, r *kafka.Reader, label string, handle func(Order)) error {
	panic("TODO: implement the read loop")
}

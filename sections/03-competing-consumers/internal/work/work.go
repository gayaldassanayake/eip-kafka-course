package work

import (
	"encoding/json"
	"time"
)

const Topic = "pick-tasks"
const Group = "pickers"

// Task is a single warehouse pick job. The TaskID also acts as the Kafka key
// so identical tasks go to the same partition (idempotency-friendly).
type Task struct {
	TaskID   string `json:"taskId"`
	OrderID  string `json:"orderId"`
	ItemSKU  string `json:"itemSku"`
	Quantity int    `json:"quantity"`
}

func (t Task) Marshal() ([]byte, error) { return json.Marshal(t) }
func (t Task) Key() []byte              { return []byte(t.TaskID) }

func Unmarshal(b []byte) (Task, error) {
	var t Task
	err := json.Unmarshal(b, &t)
	return t, err
}

// Simulate work taking roughly d. Used by both the runtime worker and the
// integration test so we have a predictable per-task latency.
func Simulate(d time.Duration) { time.Sleep(d) }

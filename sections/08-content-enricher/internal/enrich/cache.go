package enrich

import (
	"encoding/json"
	"sync"
)

const (
	TopicUsers    = "users"
	TopicThin     = "orders-thin"
	TopicEnriched = "orders-enriched"
)

type User struct {
	UserID  string `json:"userId"`
	Address string `json:"address"`
	Tier    string `json:"tier"` // bronze / silver / gold
}

type ThinOrder struct {
	OrderID string  `json:"orderId"`
	UserID  string  `json:"userId"`
	Amount  float64 `json:"amount"`
}

type EnrichedOrder struct {
	OrderID string  `json:"orderId"`
	UserID  string  `json:"userId"`
	Amount  float64 `json:"amount"`
	Address string  `json:"address"`
	Tier    string  `json:"tier"`
}

func Marshal(v any) []byte { b, _ := json.Marshal(v); return b }

// UserCache is a tiny KTable-equivalent. A "side consumer" calls Put on every
// users-topic message; the main consumer calls Get on every order to enrich.
//
// TODO: make this thread-safe — Put and Get can race. Use a sync.RWMutex.
type UserCache struct {
	mu sync.RWMutex
	m  map[string]User
}

func NewUserCache() *UserCache { return &UserCache{m: make(map[string]User)} }

// TODO: take the write lock, store u keyed by u.UserID.
func (c *UserCache) Put(u User) {
	panic("TODO: lock c.mu, set c.m[u.UserID] = u")
}

// TODO: take the read lock, return c.m[userID] and a found bool.
func (c *UserCache) Get(userID string) (User, bool) {
	panic("TODO: lock c.mu (read), return c.m[userID] and ok")
}

func (c *UserCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}

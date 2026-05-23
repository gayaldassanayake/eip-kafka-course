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

// UserCache is a tiny KTable-equivalent. The side consumer calls Put on every
// users-topic message; the main consumer calls Get on every order.
type UserCache struct {
	mu sync.RWMutex
	m  map[string]User
}

func NewUserCache() *UserCache { return &UserCache{m: make(map[string]User)} }

func (c *UserCache) Put(u User) {
	c.mu.Lock()
	c.m[u.UserID] = u
	c.mu.Unlock()
}

func (c *UserCache) Get(userID string) (User, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	u, ok := c.m[userID]
	return u, ok
}

func (c *UserCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}

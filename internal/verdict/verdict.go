// Package verdict defines the analyzer's per-route verdicts and how they are kept in Redis.
// The analyzer writes them and the gateway reads them, so neither imports the other.
package verdict

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/harshsharma2112/ai-assisted-api-gateway/internal/llm"
)

// LevelElevated is the only level in v1: the route looks unhealthy.
const LevelElevated = "elevated"

const keyPrefix = "verdict:"

// Verdict is the analyzer's short-lived judgement about one route. Level comes from the
// statistical check alone. Explanation is advisory text and never decides anything.
type Verdict struct {
	Route       string           `json:"route"`
	Level       string           `json:"level"`
	Reason      string           `json:"reason"`
	ErrorRate   float64          `json:"error_rate"`
	Baseline    float64          `json:"baseline_error_rate"`
	Created     time.Time        `json:"created"`
	ExpiresAt   time.Time        `json:"expires_at"`
	Explanation *llm.Explanation `json:"explanation,omitempty"`
}

var routeNameRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func key(route string) string { return keyPrefix + route }

// RedisStore keeps verdicts in Redis. It is safe for concurrent use.
type RedisStore struct {
	client *redis.Client
}

// NewRedisStore creates a client for the Redis server at addr (host:port).
func NewRedisStore(addr string) *RedisStore {
	return &RedisStore{client: redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		MaxRetries:   1,
	})}
}

// Put stores v under its route and makes it disappear after ttl. A later Put for the
// same route replaces the earlier verdict. It refuses a ttl of zero or less.
func (s *RedisStore) Put(ctx context.Context, v Verdict, ttl time.Duration) error {
	if !routeNameRE.MatchString(v.Route) {
		return fmt.Errorf("verdict: invalid route name %.20q", v.Route)
	}
	if ttl < time.Millisecond {
		return errors.New("verdict: ttl must be positive: a verdict without an expiry could stay forever")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("verdict: encode: %w", err)
	}
	if err := s.client.Set(ctx, key(v.Route), b, ttl).Err(); err != nil {
		return fmt.Errorf("verdict: store %s: %w", v.Route, err)
	}
	return nil
}

// Fetch returns the current verdict for each route that has a valid one. A missing,
// malformed or mismatched value is treated as "no verdict": the gateway then does nothing.
func (s *RedisStore) Fetch(ctx context.Context, routes []string) (map[string]Verdict, error) {
	out := make(map[string]Verdict, len(routes))
	if len(routes) == 0 {
		return out, nil
	}
	keys := make([]string, len(routes))
	for i, r := range routes {
		keys[i] = key(r)
	}
	vals, err := s.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("verdict: fetch: %w", err)
	}
	for i, raw := range vals {
		str, ok := raw.(string)
		if !ok {
			continue // nil: no verdict for this route
		}
		var v Verdict
		if json.Unmarshal([]byte(str), &v) != nil || v.Route != routes[i] {
			continue
		}
		out[routes[i]] = v
	}
	return out, nil
}

// Close releases the connections.
func (s *RedisStore) Close() error { return s.client.Close() }

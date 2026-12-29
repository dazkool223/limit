package redisstore

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dazkool223/limit"
)

var ctx = context.Background()

// newClient connects to the Redis at LIMIT_REDIS_ADDR and picks an unused prefix.
func newClient(t *testing.T) (*redis.Client, string) {
	t.Helper()
	addr := os.Getenv("LIMIT_REDIS_ADDR")
	if addr == "" {
		t.Skip("set LIMIT_REDIS_ADDR to run the Redis tests")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("{test-%d-%d}:", time.Now().UnixNano(), rand.Int63())
	t.Cleanup(func() {
		if keys, _ := c.Keys(ctx, prefix+"*").Result(); len(keys) > 0 {
			c.Del(ctx, keys...)
		}
		c.Close()
	})
	return c, prefix
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func claim(key string, n int64) limit.Claim {
	return limit.Claim{Key: key, Limit: limit.Limit{Max: n, Per: time.Minute}}
}

// sameError compares what callers can observe. Memory rounds a wait to the
// nanosecond and Redis to the microsecond.
func sameError(a, b error) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	var da, db *limit.DeniedError
	if errors.As(a, &da) && errors.As(b, &db) {
		diff := db.RetryAfter - da.RetryAfter
		x, y := *da, *db
		x.RetryAfter, y.RetryAfter = 0, 0
		return x == y && diff >= -time.Microsecond && diff <= 2*time.Microsecond
	}
	for _, target := range []error{limit.ErrDenied, limit.ErrTooLarge, limit.ErrLeaseClosed, limit.ErrLeaseExpired, limit.ErrUnknownLease} {
		if errors.Is(a, target) != errors.Is(b, target) {
			return false
		}
	}
	return true
}

// TestMatchesMemory runs random operations on both stores and requires the same
// result from every one, including late, repeated and invalid calls.
func TestMatchesMemory(t *testing.T) {
	limits := map[string]limit.Limit{
		"a": {Max: 10_000, Per: time.Minute, Overdraft: 1000},
		"b": {Max: 7_001, Per: 13 * time.Second},
		"c": {Max: 15_000, Per: time.Minute, Overdraft: limit.Unlimited},
		"d": {Max: 3, Per: time.Hour, Overdraft: 1},
	}
	names := []string{"a", "b", "c", "d"}
	for seed := int64(0); seed < 24; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			client, prefix := newClient(t)
			now := time.Unix(1_700_000_000, 0)
			clock := func() time.Time { return now }
			mem := limit.NewMemory(limit.MemoryConfig{Now: clock, Retention: time.Minute})
			red := New(client, Config{Now: clock, Retention: time.Minute, Prefix: prefix})
			r := rand.New(rand.NewSource(seed))
			type pair struct{ m, r string }
			var leases []pair
			outcomes := map[string]int{}

			for step := 0; step < 1500; step++ {
				var em, er error
				op := "reserve"
				if n := r.Intn(10); n >= 4 && len(leases) > 0 {
					p := leases[max(0, len(leases)-1-r.Intn(25))] // often already closed
					switch {
					case n < 7:
						op = "extend"
						x := limit.ExtendRequest{Total: 1 + r.Int63n(9000), Force: r.Intn(2) == 0}
						if r.Intn(3) > 0 {
							x.Used = r.Int63n(x.Total * 5 / 4) // sometimes past what was reserved
						}
						em, er = mem.Extend(ctx, p.m, x), red.Extend(ctx, p.r, x)
					case n < 9:
						op = "settle"
						actual := []int64{0, 100, r.Int63n(6000)}[r.Intn(3)]
						em, er = mem.Settle(ctx, p.m, actual), red.Settle(ctx, p.r, actual)
					default:
						op = "cancel"
						em, er = mem.Cancel(ctx, p.m), red.Cancel(ctx, p.r)
					}
				} else {
					req := limit.ReserveRequest{Amount: 1 + r.Int63n(4000), TTL: time.Duration(1+r.Intn(30_000)) * time.Millisecond}
					for _, i := range r.Perm(3)[:1+r.Intn(3)] {
						l := limits[names[i]]
						if r.Intn(20) == 0 {
							l.Max -= 500 // the policy changed
						}
						req.Claims = append(req.Claims, limit.Claim{Key: names[i], Limit: l})
					}
					if r.Intn(10) == 0 {
						req.Claims, req.Amount = []limit.Claim{{Key: "d", Limit: limits["d"]}}, 1+r.Int63n(4)
					}
					var p pair
					p.m, em = mem.Reserve(ctx, req)
					p.r, er = red.Reserve(ctx, req)
					if em == nil && er == nil {
						leases = append(leases, p)
					}
				}
				if !sameError(em, er) {
					t.Fatalf("step %d %s:\nmemory %v\nredis  %v", step, op, em, er)
				}
				outcomes[fmt.Sprintf("%s ok=%v", op, em == nil)]++

				key := names[r.Intn(len(names))]
				mu, mh := mem.Usage(key)
				ru, rh, err := red.Usage(ctx, key)
				noErr(t, err)
				if mu != ru || mh != rh {
					t.Fatalf("step %d %s, key %s: memory used=%d held=%d, redis used=%d held=%d", step, op, key, mu, mh, ru, rh)
				}
				if r.Intn(2) == 0 {
					now = now.Add(time.Duration(r.Int63n(4_000_000)) * time.Microsecond)
				}
			}
			for _, want := range []string{"reserve ok=true", "reserve ok=false", "extend ok=true", "extend ok=false", "settle ok=true", "settle ok=false"} {
				if outcomes[want] < 20 {
					t.Errorf("only %d of %q, so the test proves little: %v", outcomes[want], want, outcomes)
				}
			}
		})
	}
}

func TestSeveralServersNeverOverAdmit(t *testing.T) {
	client, prefix := newClient(t)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for server := 0; server < 4; server++ {
		conn := redis.NewClient(client.Options())
		defer conn.Close()
		s := New(conn, Config{Prefix: prefix})
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req := limit.ReserveRequest{Amount: 300, TTL: time.Minute, Claims: []limit.Claim{
					{Key: "k", Limit: limit.Limit{Max: 10_000, Per: 1000 * time.Hour}}, // drains nothing during the test
				}}
				if _, err := s.Reserve(ctx, req); err == nil {
					admitted.Add(1)
				} else if !errors.Is(err, limit.ErrDenied) {
					t.Error(err)
				}
			}()
		}
	}
	wg.Wait()
	if n := admitted.Load(); n != 33 {
		t.Errorf("admitted %d, want 33", n)
	}
}

func TestServerClockAndCleanup(t *testing.T) {
	client, prefix := newClient(t)
	s := New(client, Config{Prefix: prefix, Retention: 100 * time.Millisecond})
	req := limit.ReserveRequest{Amount: 60, TTL: 200 * time.Millisecond, Claims: []limit.Claim{claim("k", 100)}}
	_, err := s.Reserve(ctx, req)
	noErr(t, err)
	if _, err := s.Reserve(ctx, req); !errors.Is(err, limit.ErrDenied) {
		t.Fatalf("got %v, want ErrDenied", err)
	}
	time.Sleep(250 * time.Millisecond) // the first lease expires
	_, err = s.Reserve(ctx, req)
	noErr(t, err)

	keys, err := client.Keys(ctx, prefix+"*").Result()
	noErr(t, err)
	if len(keys) == 0 {
		t.Fatal("no keys found")
	}
	for _, k := range keys {
		if ttl := client.PTTL(ctx, k).Val(); ttl <= 0 {
			t.Errorf("%s never expires", k)
		}
	}
	time.Sleep(1600 * time.Millisecond)
	if keys, _ := client.Keys(ctx, prefix+"*").Result(); len(keys) != 0 {
		t.Errorf("left behind: %q", keys)
	}
}

func TestRepeatedReserveHoldsOnce(t *testing.T) {
	client, prefix := newClient(t)
	s := New(client, Config{Prefix: prefix})
	for i := 0; i < 2; i++ { // as the client library does after a lost reply
		_, err := s.run(ctx, "reserve", "same-id", 40, micros(time.Minute), "k", 100, int64(time.Hour), 0)
		noErr(t, err)
	}
	if _, held, err := s.Usage(ctx, "k"); err != nil || held != 40 {
		t.Fatalf("held=%d err=%v, want 40", held, err)
	}
}

func TestUnusualKeys(t *testing.T) {
	client, prefix := newClient(t)
	s := New(client, Config{Prefix: prefix})
	for _, key := range []string{"", "a b\nc", "\xff\x00", "k:1", "{x}"} {
		id, err := s.Reserve(ctx, limit.ReserveRequest{Amount: 10, TTL: time.Minute, Claims: []limit.Claim{
			{Key: key, Limit: limit.Limit{Max: 100, Per: time.Hour}},
		}})
		noErr(t, err)
		noErr(t, s.Settle(ctx, id, 10))
		if used, held, err := s.Usage(ctx, key); err != nil || used != 10 || held != 0 {
			t.Errorf("%q: used=%d held=%d err=%v", key, used, held, err)
		}
	}
}

func TestAppsWorkUnchanged(t *testing.T) {
	client, prefix := newClient(t)
	apps, err := limit.ParseApps([]byte("apps: {chat: {limit: 1000/day}}"), New(client, Config{Prefix: prefix}))
	noErr(t, err)
	call, err := apps.Start(ctx, "chat", "k")
	noErr(t, err)
	noErr(t, call.Use(250))
	noErr(t, call.Close())
	used, held, err := New(client, Config{Prefix: prefix}).Usage(ctx, "chat/k")
	if err != nil || used != 250 || held != 0 {
		t.Errorf("used=%d held=%d err=%v", used, held, err)
	}
}

func TestUnreachableRedisIsNotADenial(t *testing.T) {
	c := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer c.Close()
	_, err := New(c, Config{}).Reserve(ctx, limit.ReserveRequest{Amount: 1, TTL: 1, Claims: []limit.Claim{claim("k", 1)}})
	if err == nil || errors.Is(err, limit.ErrDenied) {
		t.Errorf("got %v, want a connection error", err)
	}
}

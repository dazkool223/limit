// Command server is a small HTTP app protected by the shared rate limiter.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dazkool223/limit/internal/limiter"
)

func main() {
	if err := run(); err != nil {
		slog.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var env envReader
	addr := env.str("LISTEN_ADDR", ":8080")
	redisAddr := env.str("REDIS_ADDR", "localhost:6379")
	instance := env.str("INSTANCE", "app")
	cfg := limiter.Config{Rate: env.positive("RATE", 100), Burst: env.positive("BURST", 50)}
	instances := int(env.positive("INSTANCES", 3))
	lease := int(env.positive("LEASE_TOKENS", 1))
	timeout := env.duration("REDIS_TIMEOUT", 50*time.Millisecond)
	cooldown := env.duration("BREAKER_COOLDOWN", 500*time.Millisecond)
	threshold := int(env.positive("BREAKER_THRESHOLD", 5))
	mode, err := limiter.ParseFailureMode(env.str("FAILURE_MODE", "local"))
	if err = errors.Join(env.err, err); err != nil {
		return err
	}

	log := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("instance", instance)
	redis.SetLogger(quiet{}) // the breaker already logs each outage once

	client := limiter.NewClient(redisAddr, timeout)
	defer client.Close()
	resilient := limiter.NewResilient(limiter.NewRedis(client, cfg), cfg, limiter.ResilientOptions{
		Mode: mode, Instances: instances, Timeout: timeout,
		Threshold: threshold, Cooldown: cooldown, Logger: log,
	})

	var shared limiter.Limiter = resilient
	if lease = cfg.LeaseSize(lease, instances); lease > 1 {
		shared = limiter.NewLeased(resilient, cfg, instances, lease)
	}

	hello := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, "hello from %s\n", instance)
	})
	mux := http.NewServeMux()
	mux.Handle("GET /limited", limit(shared, cfg, hello))
	mux.Handle("GET /naive", limit(limiter.NewNaive(client, cfg), cfg, hello)) // racy on purpose
	mux.Handle("GET /unlimited", hello)                                        // latency baseline
	// Healthy without Redis on purpose. If this checked Redis, a Redis outage
	// would take every instance out of the load balancer at once.
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})

	srv := &http.Server{
		Addr:              addr,
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Instance", instance)
			mux.ServeHTTP(w, r)
		}),
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr, "rate", cfg.Rate, "burst", cfg.Burst, "failure_mode", mode, "lease_tokens", lease)

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	}
}

func limit(l limiter.Limiter, cfg limiter.Config, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d, err := l.Allow(r.Context(), clientKey(r))
		if err != nil { // only /naive can get here
			http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
			return
		}
		h := w.Header()
		h.Set("X-RateLimit-Limit", strconv.Itoa(int(cfg.Burst)))
		h.Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
		h.Set("X-RateLimit-Source", string(d.Source))
		if d.Allowed {
			next.ServeHTTP(w, r)
			return
		}
		h.Set("Retry-After", strconv.Itoa(int(math.Ceil(d.RetryAfter.Seconds()))))
		if d.Source == limiter.SourceClosed {
			// The client did nothing wrong, so 429 would be a lie.
			http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
			return
		}
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
	})
}

// clientKey picks the bucket. A real service would use an authenticated ID;
// anyone can invent an X-API-Key and get a fresh bucket.
func clientKey(r *http.Request) string {
	if k := r.Header.Get("X-API-Key"); k != "" {
		return "key:" + k
	}
	return "ip:" + r.Header.Get("X-Real-IP") // set by nginx
}

type quiet struct{}

func (quiet) Printf(context.Context, string, ...any) {}

// envReader reads settings and keeps the errors, so a bad value stops startup.
type envReader struct{ err error }

func (e *envReader) str(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func (e *envReader) positive(name string, def float64) float64 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || !(f >= 1) || math.IsInf(f, 0) {
		e.err = errors.Join(e.err, fmt.Errorf("%s=%q: want a number of at least 1", name, v))
	}
	return f
}

func (e *envReader) duration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		e.err = errors.Join(e.err, fmt.Errorf("%s=%q: want a duration such as 50ms", name, v))
	}
	return d
}

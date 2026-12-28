// Command loadtest drives traffic through the load balancer and checks the
// numbers. It exits non-zero when the shared limit did not hold.
//
//	loadtest shared   steady load on one key, live table, pass/fail verdict
//	loadtest race     atomic script vs naive read-then-write, by concurrency
//	loadtest latency  what the limiter adds to each request
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"
)

func main() {
	mode, args := "shared", os.Args[1:]
	if len(args) > 0 && args[0][0] != '-' {
		mode, args = args[0], args[1:]
	}
	modes := map[string]func([]string) error{"shared": shared, "race": race, "latency": latency}
	f, ok := modes[mode]
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown mode %q: want shared, race or latency\n", mode)
		os.Exit(2)
	}
	if err := f(args); err != nil {
		fmt.Fprintln(os.Stderr, "\nFAIL:", err)
		os.Exit(1)
	}
}

type options struct {
	url, out    string
	rate, burst float64
}

func flags(mode string) (*flag.FlagSet, *options) {
	o := &options{}
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	fs.StringVar(&o.url, "url", envStr("TARGET", "http://localhost:8080"), "load balancer address")
	fs.StringVar(&o.out, "csv", "", "also write results to this CSV file")
	fs.Float64Var(&o.rate, "limit", envNum("RATE", 100), "configured limit, requests per second")
	fs.Float64Var(&o.burst, "burst", envNum("BURST", 50), "configured burst")
	return fs, o
}

// --- sending requests ---

type result struct {
	at       time.Duration // completion time since the start
	latency  time.Duration
	status   int // 0 on a transport error
	instance string
	source   string
}

type target struct {
	client *http.Client
	url    string
}

func newTarget(base, path string) *target {
	return &target{url: base + path, client: &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512},
	}}
}

// send issues one request. Latency counts from due, the moment the request was
// scheduled, so time spent queueing behind a slow server is not hidden.
func (t *target) send(key string, start, due time.Time) result {
	req, err := http.NewRequest(http.MethodGet, t.url, nil)
	if err != nil {
		panic(err) // the URL was already used by waitReady
	}
	req.Header.Set("X-API-Key", key)
	resp, err := t.client.Do(req)
	r := result{}
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		r.status = resp.StatusCode
		r.instance = resp.Header.Get("X-Instance")
		r.source = resp.Header.Get("X-RateLimit-Source")
	}
	r.at, r.latency = time.Since(start), time.Since(due)
	return r
}

func waitReady(base string) error {
	c := http.Client{Timeout: time.Second}
	var err error
	for range 30 {
		var resp *http.Response
		if resp, err = c.Get(base + "/healthz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			err = fmt.Errorf("status %s", resp.Status)
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("%s is not ready: %w", base, err)
}

// steadyLoad sends about rps requests per second whether or not earlier ones
// have finished. Real clients do not slow down because the server did.
//
// Gaps between requests are random (a Poisson process). With an even beat, the
// token refill falls into step with the round-robin and one instance appears to
// get every token.
func steadyLoad(t *target, rps int, d time.Duration, key func(i int) string, emit func(result)) time.Time {
	start := time.Now()
	var wg sync.WaitGroup
	next := time.Duration(0)
	for i := 0; ; i++ {
		next += time.Duration(rand.ExpFloat64() / float64(rps) * float64(time.Second))
		if next >= d {
			break
		}
		due := start.Add(next)
		time.Sleep(time.Until(due))
		wg.Go(func() { emit(t.send(key(i), start, due)) })
	}
	wg.Wait()
	return start
}

func freshKey(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// --- shared: does one limit hold across all instances? ---

type second struct {
	sent, allowed, denied, errors int
	redis, fallback               int
	byInstance                    map[string]int
	latencies                     []time.Duration
}

func shared(args []string) error {
	fs, o := flags("shared")
	rps := fs.Int("rps", 600, "requests per second to send")
	dur := fs.Duration("duration", 10*time.Second, "how long to send")
	outages := fs.Int("outages", 0, "times Redis will be killed and restarted during the run")
	fs.Parse(args)
	if *rps < 1 || dur.Seconds() < 1 {
		return fmt.Errorf("want -rps of at least 1 and -duration of at least 1s")
	}
	if err := waitReady(o.url); err != nil {
		return err
	}

	fmt.Printf("One client, one key. Sending %d req/s for %s against a limit of %g req/s (burst %g).\n\n",
		*rps, *dur, o.rate, o.burst)
	names := []string{"app1", "app2", "app3"}
	fmt.Printf("%5s %6s %8s %7s %7s  | %-20s | %8s %8s  %s\n",
		"time", "sent", "allowed", "denied", "errors", "allowed by instance", "p50", "p99", "decided by")

	var mu sync.Mutex
	secs := make([]second, int(math.Ceil(dur.Seconds()))+6) // room for late replies
	emit := func(r result) {
		mu.Lock()
		defer mu.Unlock()
		s := &secs[min(int(r.at.Seconds()), len(secs)-1)]
		if s.byInstance == nil {
			s.byInstance = map[string]int{}
		}
		s.sent++
		s.latencies = append(s.latencies, r.latency)
		switch r.status {
		case http.StatusOK:
			s.allowed++
			s.byInstance[r.instance]++
		case http.StatusTooManyRequests, http.StatusServiceUnavailable:
			s.denied++
		default:
			s.errors++
		}
		switch r.source {
		case "redis":
			s.redis++
		case "":
		default:
			s.fallback++
		}
	}

	printed := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(printed)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for i := range int(dur.Seconds()) {
			select {
			case <-tick.C:
			case <-stop:
			}
			mu.Lock()
			s := secs[i]
			inst := fmt.Sprintf("%5d  %5d  %5d", s.byInstance[names[0]], s.byInstance[names[1]], s.byInstance[names[2]])
			fmt.Printf("%4ds %6d %8d %7d %7d  | %-20s | %6.1fms %6.1fms  %s\n", i+1, s.sent, s.allowed, s.denied,
				s.errors, inst, ms(quantile(s.latencies, .5)), ms(quantile(s.latencies, .99)), s.decidedBy())
			mu.Unlock()
		}
	}()

	start := steadyLoad(newTarget(o.url, "/limited"), *rps, *dur, always(freshKey("shared")), emit)
	elapsed := time.Since(start)
	close(stop)
	<-printed

	total, perInstance := second{}, map[string]int{}
	rows := [][]string{{"second", "sent", "allowed", "denied", "errors", "redis", "fallback", "p50_ms", "p99_ms"}}
	for i, s := range secs {
		total.sent += s.sent
		total.allowed += s.allowed
		total.errors += s.errors
		for k, v := range s.byInstance {
			perInstance[k] += v
		}
		if i < int(dur.Seconds()) {
			rows = append(rows, []string{strconv.Itoa(i + 1), strconv.Itoa(s.sent), strconv.Itoa(s.allowed),
				strconv.Itoa(s.denied), strconv.Itoa(s.errors), strconv.Itoa(s.redis), strconv.Itoa(s.fallback),
				num(ms(quantile(s.latencies, .5))), num(ms(quantile(s.latencies, .99)))})
		}
	}
	if err := writeCSV(o.out, rows); err != nil {
		return err
	}

	// A token bucket may admit its burst plus everything refilled since.
	steady := o.burst + o.rate*elapsed.Seconds()
	// Each outage can hand out up to two more bursts: the local buckets start
	// full, and Redis comes back empty, which also means full. Instances notice
	// recovery at slightly different moments, worth at most about a second of
	// overlap between local and shared limits.
	budget := steady + float64(*outages)*(2*o.burst+o.rate)

	fmt.Printf("\nsent %d, allowed %d (app1 %d, app2 %d, app3 %d), errors %d\n", total.sent, total.allowed,
		perInstance[names[0]], perInstance[names[1]], perInstance[names[2]], total.errors)
	fmt.Printf("most the limit permits in %.1fs: %.0f\n", elapsed.Seconds(), budget)

	switch {
	case float64(total.allowed) > budget:
		return fmt.Errorf("the limit leaked: %d allowed, %.0f permitted", total.allowed, budget)
	case total.errors > 0:
		return fmt.Errorf("%d requests got neither an answer nor a refusal", total.errors)
	case len(perInstance) < 3:
		return fmt.Errorf("only %d instances served traffic, want 3", len(perInstance))
	case float64(total.allowed) < 0.95*steady:
		return fmt.Errorf("too strict: %d allowed, expected about %.0f", total.allowed, steady)
	}
	fmt.Println("PASS: three instances enforced one limit.")
	return nil
}

func (s second) decidedBy() string {
	switch {
	case s.fallback == 0 && s.redis == 0:
		return "nobody"
	case s.fallback == 0:
		return "redis"
	case s.redis == 0:
		return "FALLBACK"
	}
	return "redis + FALLBACK"
}

func always(key string) func(int) string { return func(int) string { return key } }

// --- race: why the script has to be atomic ---

func race(args []string) error {
	fs, o := flags("race")
	n := fs.Int("n", 2000, "requests per measurement")
	fs.Parse(args)
	if err := waitReady(o.url); err != nil {
		return err
	}

	fmt.Printf("%d requests on one key, limit %g req/s, burst %g.\n\n", *n, o.rate, o.burst)
	fmt.Printf("%11s | %-26s | %-26s\n", "", "atomic Lua script", "naive GET, then SET")
	fmt.Printf("%11s | %8s %9s %6s  | %8s %9s %6s\n", "concurrency", "allowed", "permitted", "ratio", "allowed", "permitted", "ratio")

	rows := [][]string{{"concurrency", "path", "allowed", "permitted", "ratio"}}
	var leaked error
	for _, c := range []int{1, 2, 4, 8, 16, 32, 64} {
		fmt.Printf("%11d", c)
		for _, path := range []string{"/limited", "/naive"} {
			allowed, elapsed := inParallel(newTarget(o.url, path), c, *n)
			permitted := o.burst + o.rate*elapsed.Seconds()
			ratio := float64(allowed) / permitted
			fmt.Printf(" | %8d %9.0f %5.2fx ", allowed, permitted, ratio)
			rows = append(rows, []string{strconv.Itoa(c), path, strconv.Itoa(allowed), num(permitted), num(ratio)})
			if path == "/limited" && float64(allowed) > permitted {
				leaked = fmt.Errorf("atomic limiter leaked at concurrency %d", c)
			}
		}
		fmt.Println()
	}
	if err := writeCSV(o.out, rows); err != nil {
		return err
	}
	return leaked
}

// inParallel sends n requests from c workers that never pause.
func inParallel(t *target, c, n int) (allowed int, elapsed time.Duration) {
	key, start := freshKey("race"), time.Now()
	jobs := make(chan struct{}, n)
	for range n {
		jobs <- struct{}{}
	}
	close(jobs)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range c {
		wg.Go(func() {
			for range jobs {
				if t.send(key, start, time.Now()).status == http.StatusOK {
					mu.Lock()
					allowed++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	return allowed, time.Since(start)
}

// --- latency: what does the limiter cost? ---

func latency(args []string) error {
	fs, o := flags("latency")
	dur := fs.Duration("duration", 8*time.Second, "how long to measure each point")
	fs.Parse(args)
	if err := waitReady(o.url); err != nil {
		return err
	}
	fmt.Printf("%6s  %-22s %8s %8s %8s\n", "req/s", "endpoint", "p50", "p95", "p99")
	rows := [][]string{{"rps", "path", "p50_ms", "p95_ms", "p99_ms"}}
	for _, rps := range []int{500, 1000, 2000} {
		for _, path := range []string{"/unlimited", "/limited"} {
			// Spread the load over enough keys that every request is allowed. An
			// allowed request is the expensive case: the script also writes.
			prefix, keys := freshKey("latency"), max(1, int(2*float64(rps)/o.rate))
			var mu sync.Mutex
			var all []time.Duration
			bad := 0
			steadyLoad(newTarget(o.url, path), rps, *dur,
				func(i int) string { return prefix + "-" + strconv.Itoa(i%keys) },
				func(r result) {
					mu.Lock()
					defer mu.Unlock()
					if r.status != http.StatusOK {
						bad++
					}
					if r.at > time.Second { // skip connection setup
						all = append(all, r.latency)
					}
				})
			if bad > 0 {
				return fmt.Errorf("%s at %d req/s: %d requests were not allowed", path, rps, bad)
			}
			p50, p95, p99 := ms(quantile(all, .5)), ms(quantile(all, .95)), ms(quantile(all, .99))
			fmt.Printf("%6d  %-22s %6.2fms %6.2fms %6.2fms\n", rps, path, p50, p95, p99)
			rows = append(rows, []string{strconv.Itoa(rps), path, num(p50), num(p95), num(p99)})
		}
	}
	return writeCSV(o.out, rows)
}

// --- helpers ---

func quantile(d []time.Duration, q float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(d))
	return s[int(math.Ceil(q*float64(len(s))))-1]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
func num(f float64) string       { return strconv.FormatFloat(f, 'f', 3, 64) }

func writeCSV(path string, rows [][]string) error {
	if path == "" {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := csv.NewWriter(f).WriteAll(rows); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func envStr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envNum(name string, def float64) float64 {
	if f, err := strconv.ParseFloat(os.Getenv(name), 64); err == nil {
		return f
	}
	return def
}

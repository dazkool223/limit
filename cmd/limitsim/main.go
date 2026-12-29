// Command limitsim compares the limiter's modes under simulated LLM traffic,
// with the in-memory store and, if given an address, with Redis.
//
//	go run ./cmd/limitsim -redis localhost:6379
//
// Traffic runs in virtual time and is the same for every mode and store.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dazkool223/limit"
	"github.com/dazkool223/limit/redisstore"
)

var strategies = []string{"strict", "balanced", "balanced + typical", "finish", "count after"}

// setup is where limiter state lives.
type setup struct {
	name    string
	servers int
	redis   bool
}

type cell struct {
	scenario, strategy int
	setup              setup
}

func main() {
	addr := flag.String("redis", "", "Redis address; without it only the in-memory store runs")
	flag.Parse()
	if err := run(os.Stdout, *addr); err != nil {
		fmt.Fprintln(os.Stderr, "limitsim:", err)
		os.Exit(1)
	}
}

func run(w io.Writer, addr string) error {
	var client *redis.Client
	setups := []setup{{"memory, 1 server", 1, false}, {"memory, 3 servers", 3, false}}
	if addr != "" {
		client = redis.NewClient(&redis.Options{Addr: addr})
		defer client.Close()
		if err := client.Ping(context.Background()).Err(); err != nil {
			return err
		}
		setups = append(setups, setup{"Redis, 1 server", 1, true}, setup{"Redis, 3 servers", 3, true})
	}

	results, err := runAll(client, setups)
	if err != nil {
		return err
	}
	report(w, setups, results)
	return latency(w, client)
}

// runAll simulates every combination, several at a time.
func runAll(client *redis.Client, setups []setup) (map[cell]result, error) {
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		firstErr error
		results  = map[cell]result{}
		slots    = make(chan struct{}, runtime.GOMAXPROCS(0))
	)
	batch := time.Now().UnixNano()
	for sc := range scenarios {
		for st := range strategies {
			for si, su := range setups {
				for seed := 0; seed < runsPerCell; seed++ {
					wg.Add(1)
					slots <- struct{}{}
					go func() {
						defer func() { <-slots; wg.Done() }()
						prefix := fmt.Sprintf("{sim-%d-%d-%d-%d-%d}:", batch, sc, st, si, seed)
						res, err := runCell(client, prefix, cell{sc, st, su}, int64(seed))
						mu.Lock()
						defer mu.Unlock()
						if err != nil && firstErr == nil {
							firstErr = err
						}
						k := cell{sc, st, su}
						sum := results[k]
						sum.add(res)
						results[k] = sum
					}()
				}
			}
		}
	}
	wg.Wait()
	return results, firstErr
}

func runCell(client *redis.Client, prefix string, c cell, seed int64) (result, error) {
	vt := &clock{t: time.Unix(1_700_000_000, 0)}
	var servers []server
	for i := 0; i < c.setup.servers; i++ {
		var store limit.Store = limit.NewMemory(limit.MemoryConfig{Now: vt.now})
		if c.setup.redis {
			store = redisstore.New(client, redisstore.Config{Prefix: prefix, Now: vt.now})
		}
		var s server
		var err error
		switch name := strategies[c.strategy]; name {
		case "count after":
			s, err = newAfterServer(store)
		case "balanced + typical":
			s, err = newModeServer("balanced", scenarios[c.scenario].typical, store, vt.now)
		default:
			s, err = newModeServer(name, 0, store, vt.now)
		}
		if err != nil {
			return result{}, err
		}
		servers = append(servers, s)
	}
	res, err := simulate(scenarios[c.scenario].traffic(rand.New(rand.NewSource(seed))), servers, vt)
	if c.setup.redis {
		cleanup(client, prefix)
	}
	return res, err
}

// cleanup deletes the keys of one simulated run.
func cleanup(client *redis.Client, prefix string) {
	ctx := context.Background()
	it := client.Scan(ctx, 0, prefix+"*", 1000).Iterator()
	var keys []string
	for it.Next(ctx) {
		keys = append(keys, it.Val())
	}
	for len(keys) > 0 {
		n := min(len(keys), 1000)
		client.Del(ctx, keys[:n]...)
		keys = keys[n:]
	}
}

func percent[T int | int64](a, b T) string {
	if b == 0 {
		return "-"
	}
	return fmt.Sprintf("%.0f%%", 100*float64(a)/float64(b))
}

func report(w io.Writer, setups []setup, results map[cell]result) {
	fmt.Fprintf(w, "# Simulation results\n\n")
	fmt.Fprintf(w, "Limit: %d units a minute on one key. Each row covers %d runs of %v.\n\n", quota, runsPerCell, runLength)
	fmt.Fprintln(w, "- **False rejects**: rejected calls that would have fitted, had every cost been known. Part of Rejected.")
	fmt.Fprintln(w, "- **Wasted**: units spent on answers that were cut off, as a share of all units in finished and cut off answers.")
	fmt.Fprintln(w, "- **Peak**: highest real usage as a share of the limit, after steady refill. Above 100% the limit was broken.")
	fmt.Fprintln(w, "- **Worst minute**: most units produced in any 60 seconds, as a share of the limit.")

	single := setups[0]
	fmt.Fprintln(w, "\n\"balanced + typical\" is balanced with the `typical` setting at the scenario's average call.")
	fmt.Fprintf(w, "\n## Modes compared (%s)\n", single.name)
	for sc, s := range scenarios {
		fmt.Fprintf(w, "\n### %s\n\n%s.\n\n", s.name, s.about)
		fmt.Fprintln(w, "| Mode | Finished | Rejected | False rejects | Cut off | Wasted | Useful units/min | Peak | Worst minute |")
		fmt.Fprintln(w, "|---|---|---|---|---|---|---|---|---|")
		for st, name := range strategies {
			r := results[cell{sc, st, single}]
			fmt.Fprintf(w, "| %s | %s | %s | %s | %s | %s | %.0f | %s | %s |\n", name,
				percent(r.Finished, r.Offered), percent(r.Rejected, r.Offered), percent(r.FalseRejects, r.Offered),
				percent(r.Cut, r.Offered), percent(r.Wasted, r.Useful+r.Wasted),
				float64(r.Useful)/runLength.Minutes()/runsPerCell, percent(r.PeakLevel, quota), percent(r.WorstMinute, quota))
		}
	}

	over := slices.IndexFunc(scenarios, func(s scenario) bool { return s.name == "overload" })
	fmt.Fprintf(w, "\n## Stores compared (%s)\n\n", scenarios[over].name)
	fmt.Fprintln(w, "| Mode | Store | Finished | Cut off | Useful units/min | Peak | Worst minute |")
	fmt.Fprintln(w, "|---|---|---|---|---|---|---|")
	for st, name := range strategies {
		for _, su := range setups {
			r := results[cell{over, st, su}]
			fmt.Fprintf(w, "| %s | %s | %s | %s | %.0f | %s | %s |\n", name, su.name,
				percent(r.Finished, r.Offered), percent(r.Cut, r.Offered),
				float64(r.Useful)/runLength.Minutes()/runsPerCell, percent(r.PeakLevel, quota), percent(r.WorstMinute, quota))
		}
	}

	if len(setups) < 4 {
		return
	}
	same, total := 0, 0
	for sc := range scenarios {
		for st := range strategies {
			want := results[cell{sc, st, setups[0]}]
			for _, su := range setups[2:] {
				total++
				if results[cell{sc, st, su}] == want {
					same++
				}
			}
		}
	}
	fmt.Fprintf(w, "\n%d of %d Redis results, with 1 and 3 servers, are identical to the in-memory store on 1 server.\n", same, total)
}

// latency times the stores in real time.
func latency(w io.Writer, client *redis.Client) error {
	const workers, period = 32, 2 * time.Second
	fmt.Fprintf(w, "\n## Speed\n\nOne operation is Start then Close, on real clocks. Each worker has its own key.\n\n")
	fmt.Fprintln(w, "| Store | Median | 99th percentile | Operations/s with", workers, "workers |")
	fmt.Fprintln(w, "|---|---|---|---|")
	stores := []struct {
		name  string
		store limit.Store
	}{{"memory", limit.NewMemory(limit.MemoryConfig{Retention: time.Second})}}
	if client != nil {
		prefix := fmt.Sprintf("{sim-speed-%d}:", time.Now().UnixNano())
		defer cleanup(client, prefix)
		stores = append(stores, struct {
			name  string
			store limit.Store
		}{"Redis", redisstore.New(client, redisstore.Config{Prefix: prefix, Retention: time.Second})})
	}
	for _, s := range stores {
		apps, err := limit.ParseApps([]byte("apps: {app: {limit: 1000000000/sec}}"), s.store)
		if err != nil {
			return err
		}
		op := func(key string) error {
			c, err := apps.Start(context.Background(), "app", key)
			if err != nil {
				return err
			}
			return c.Close()
		}
		var times []time.Duration
		for end := time.Now().Add(period); time.Now().Before(end); {
			t := time.Now()
			if err := op("solo"); err != nil {
				return err
			}
			times = append(times, time.Since(t))
		}
		slices.Sort(times)

		counts := make([]int, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		begin := time.Now()
		for i := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				key := fmt.Sprint(i)
				for time.Since(begin) < period && errs[i] == nil {
					errs[i] = op(key)
					counts[i]++
				}
			}()
		}
		wg.Wait()
		took, sum := time.Since(begin), 0
		for i := range counts {
			if errs[i] != nil {
				return errs[i]
			}
			sum += counts[i]
		}
		fmt.Fprintf(w, "| %s | %v | %v | %.0f |\n", s.name, times[len(times)/2], times[len(times)*99/100], float64(sum)/took.Seconds())
	}
	return nil
}

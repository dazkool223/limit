package limit

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

const testApps = `
apps:
  strict:   {limit: 10000/min, mode: strict}
  balanced: {limit: 10000/min}
  finish:   {limit: 10000/min, mode: finish}
`

func setupApps(t *testing.T) (*Apps, *Memory, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	store := NewMemory(MemoryConfig{Now: clock.now})
	apps, err := ParseApps([]byte(testApps), store, WithClock(clock.now))
	noErr(t, err)
	return apps, store, clock
}

func start(t *testing.T, a *Apps, app string) *Call {
	t.Helper()
	c, err := a.Start(ctx, app, "k")
	if err != nil {
		t.Fatalf("Start(%s): %v", app, err)
	}
	return c
}

func startDenied(t *testing.T, a *Apps, app string) {
	t.Helper()
	if _, err := a.Start(ctx, app, "k"); !errors.Is(err, ErrDenied) {
		t.Fatalf("Start(%s) = %v, want ErrDenied", app, err)
	}
}

func TestStrictRejectsEarlyAndNeverRunsOut(t *testing.T) {
	a, m, _ := setupApps(t)
	c1, c2 := start(t, a, "strict"), start(t, a, "strict")
	wantUsage(t, m, "strict/k", 0, 8000)
	startDenied(t, a, "strict")
	noErr(t, c1.Use(4000))
	noErr(t, c2.Use(4000))
	noErr(t, c1.Close())
	noErr(t, c2.Close())
	wantUsage(t, m, "strict/k", 8000, 0)
}

// fill starts three calls that use 3,400 each: 10,200 in all, past the limit.
func fill(t *testing.T, a *Apps, app string) []*Call {
	t.Helper()
	calls := []*Call{start(t, a, app), start(t, a, app), start(t, a, app)}
	for i := 0; i < 34; i++ {
		for _, c := range calls {
			noErr(t, c.Use(100))
		}
	}
	return calls
}

func TestBalancedUsesOverdraftThenCutsOff(t *testing.T) {
	a, m, _ := setupApps(t)
	calls := fill(t, a, "balanced")
	if u, h := m.Usage("balanced/k"); u+h != 10_500 { // 3,500 reserved by each
		t.Fatalf("used=%d held=%d, want 10,500 in all", u, h)
	}
	startDenied(t, a, "balanced")

	noErr(t, calls[0].Use(200)) // takes the last 500
	err := calls[1].Use(200)
	if !errors.Is(err, ErrCutOff) || !errors.Is(err, ErrDenied) {
		t.Fatalf("got %v, want ErrCutOff and ErrDenied", err)
	}
	noErr(t, calls[0].Close())
	if err := calls[1].Use(1); !errors.Is(err, ErrCutOff) {
		t.Fatalf("a cut off call resumed: %v", err)
	}
	noErr(t, calls[1].Close())
	noErr(t, calls[2].Close())
	wantUsage(t, m, "balanced/k", 3600+3601+3400, 0)
}

func TestFinishGoesIntoDebt(t *testing.T) {
	a, m, clock := setupApps(t)
	calls := fill(t, a, "finish")
	for _, c := range calls {
		noErr(t, c.Use(600))
		noErr(t, c.Close())
	}
	wantUsage(t, m, "finish/k", 12_000, 0)
	startDenied(t, a, "finish")
	clock.advance(18 * time.Second) // drains 3,000, which makes room for 1,000
	start(t, a, "finish")
}

func TestEveryModeCapsACall(t *testing.T) {
	a, m, _ := setupApps(t)
	for _, app := range []string{"strict", "balanced", "finish"} {
		c := start(t, a, app)
		noErr(t, c.Use(4000))
		if err := c.Use(1); !errors.Is(err, ErrCutOff) || errors.Is(err, ErrDenied) {
			t.Errorf("%s: got %v, want ErrCutOff from the cap", app, err)
		}
		noErr(t, c.Close())
		wantUsage(t, m, app+"/k", 4001, 0)
	}
}

func TestAppsAndKeysAreSeparate(t *testing.T) {
	a, m, _ := setupApps(t)
	noErr(t, start(t, a, "strict").Use(10))
	other, err := a.Start(ctx, "strict", "other/key")
	noErr(t, err)
	noErr(t, other.Close())
	wantUsage(t, m, "strict/k", 0, 4000)
	wantUsage(t, m, "balanced/k", 0, 0)
	if _, err := a.Start(ctx, "missing", "k"); err == nil || errors.Is(err, ErrDenied) {
		t.Errorf("unknown app: got %v", err)
	}
}

func TestTypicalSetsTheStartingHold(t *testing.T) {
	for cfg, want := range map[string]int64{
		"limit: 10000/min":                              1000,
		"limit: 10000/min, typical: 3500":               1750,
		"limit: 10000/min, typical: 3500, mode: finish": 1750,
		"limit: 10000/min, typical: 3500, mode: strict": 4000,
		"limit: 10000/min, typical: 4000":               2000,
		"limit: 10000/min, typical: 1":                  1,
	} {
		m := NewMemory(MemoryConfig{})
		a, err := ParseApps([]byte("apps: {a: {"+cfg+"}}"), m)
		noErr(t, err)
		start(t, a, "a")
		if _, held := m.Usage("a/k"); held != want {
			t.Errorf("%s: held %d, want %d", cfg, held, want)
		}
	}
}

func TestSettleOverridesRecordedUsage(t *testing.T) {
	a, m, _ := setupApps(t)
	c := start(t, a, "balanced")
	noErr(t, c.Use(1500))
	if c.Use(-1) == nil {
		t.Error("negative usage: want an error")
	}
	noErr(t, c.Settle(1200))
	noErr(t, c.Close())
	if err := c.Use(1); !errors.Is(err, ErrLeaseClosed) {
		t.Errorf("Use after Settle: got %v", err)
	}
	wantUsage(t, m, "balanced/k", 1200, 0)
}

func TestUseKeepsACallAlive(t *testing.T) {
	a, m, clock := setupApps(t)
	for _, app := range []string{"strict", "balanced"} {
		c := start(t, a, app)
		for i := 0; i < 10; i++ {
			clock.advance(callTTL - 1)
			noErr(t, c.Use(1))
		}
		clock.advance(callTTL) // stalled for too long
		if err := c.Use(1); !errors.Is(err, ErrCutOff) || !errors.Is(err, ErrLeaseExpired) {
			t.Errorf("%s: got %v, want ErrCutOff and ErrLeaseExpired", app, err)
		}
		noErr(t, c.Close())
		wantUsage(t, m, app+"/k", 1, 0) // the first 10 drained while it ran
	}
}

func TestConfigErrors(t *testing.T) {
	for _, bad := range []string{
		"", "apps:", "apps: {a: {}}",
		"apps: {a: {limit: 10}}", "apps: {a: {limit: 10/week}}", "apps: {a: {limit: 0/min}}",
		"apps: {a: {limit: -5/min}}", "apps: {a: {limit: x/min}}",
		"apps: {a: {limit: 10/min, mode: fast}}", "apps: {a: {limit: 10/min, mod: strict}}",
		"apps: {a/b: {limit: 10/min}}",
		"apps: {a: {limit: 100/min, typical: -1}}", "apps: {a: {limit: 100/min, typical: 41}}",
		"apps: {a: {limit: 100/min, typical: long}}",
	} {
		if _, err := ParseApps([]byte(bad), NewMemory(MemoryConfig{})); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
	if _, err := LoadApps("missing.yaml", NewMemory(MemoryConfig{})); err == nil {
		t.Error("missing file: want an error")
	}
	if _, err := LoadApps("limits.example.yaml", NewMemory(MemoryConfig{})); err != nil {
		t.Error(err)
	}
}

func TestTinyLimitsWork(t *testing.T) {
	for _, mode := range []Mode{Strict, Balanced, Finish} {
		for n := 1; n <= 12; n++ {
			apps, err := ParseApps([]byte(fmt.Sprintf("apps: {a: {limit: %d/sec, mode: %s}}", n, mode)), NewMemory(MemoryConfig{}))
			noErr(t, err)
			c := start(t, apps, "a")
			noErr(t, c.Use(1))
			noErr(t, c.Close())
		}
	}
}

// TestModesStayUnderTheirCeiling runs random overlapping calls. No call exceeds
// its hold by more than one Use, so neither may the key's total.
func TestModesStayUnderTheirCeiling(t *testing.T) {
	const chunk = 50
	for app, ceiling := range map[string]int64{"strict": 10_000, "balanced": 11_000} {
		for seed := int64(0); seed < 20; seed++ {
			r := rand.New(rand.NewSource(seed))
			a, m, clock := setupApps(t)
			var calls []*Call
			cuts := int64(0)
			for step := 0; step < 3000; step++ {
				clock.advance(time.Duration(r.Int63n(int64(100 * time.Millisecond))))
				if r.Intn(10) == 0 {
					if c, err := a.Start(ctx, app, "k"); err == nil {
						calls = append(calls, c)
					} else if !errors.Is(err, ErrDenied) {
						t.Fatal(err)
					}
				}
				if len(calls) == 0 {
					continue
				}
				i := r.Intn(len(calls))
				err := calls[i].Use(r.Int63n(chunk + 1))
				if err != nil && !errors.Is(err, ErrCutOff) {
					t.Fatal(err)
				}
				if err != nil {
					cuts++
				}
				if err != nil || r.Intn(60) == 0 {
					noErr(t, calls[i].Close())
					calls = append(calls[:i], calls[i+1:]...)
				}
				if u, h := m.Usage(app + "/k"); u+h > ceiling+cuts*chunk {
					t.Fatalf("%s seed %d step %d: used=%d held=%d after %d cutoffs", app, seed, step, u, h, cuts)
				}
			}
		}
	}
}

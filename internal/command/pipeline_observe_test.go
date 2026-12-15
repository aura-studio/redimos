package command

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aura-studio/redimos/v2/internal/meta"
	"github.com/aura-studio/redimos/v2/internal/metrics"
	"github.com/aura-studio/redimos/v2/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
)

// pipelineTimeoutStore blocks exactly one String read until the command context
// expires. All other reads proceed normally, making the timeout's reply and
// telemetry position deterministic while commands in the window overlap.
type pipelineTimeoutStore struct {
	storage.Store
	timeoutPK string
	getCalls  atomic.Int64
}

func (s *pipelineTimeoutStore) GetString(ctx context.Context, pk string) ([]byte, bool, error) {
	s.getCalls.Add(1)
	if pk == s.timeoutPK {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	return s.Store.GetString(ctx, pk)
}

func seedPipelineString(t *testing.T, store *syncStore, key, value string) {
	t.Helper()
	ctx := context.Background()
	pk := "0:" + key
	if _, err := store.EnsureType(ctx, pk, string(meta.TypeString), 0); err != nil {
		t.Fatalf("seed %q meta: %v", key, err)
	}
	if err := store.SetString(ctx, pk, []byte(value)); err != nil {
		t.Fatalf("seed %q value: %v", key, err)
	}
}

// startObservedPipelineChain mirrors production assembly exactly:
// Observed -> Breaker -> Timeout -> Router.
func startObservedPipelineChain(t *testing.T, store storage.Store, breaker *storage.CircuitBreaker, timeout, slowThreshold time.Duration) (string, *prometheus.Registry, *metrics.SlowLog) {
	t.Helper()
	registry := prometheus.NewRegistry()
	m := metrics.New(metrics.Config{Registry: registry})
	slowlog := metrics.NewSlowLog(metrics.SlowlogConfig{Capacity: 32, Threshold: slowThreshold})
	router := NewRouterWithStorage(Config{MultiDB: true}, Storage{
		Store: store, Now: fixedNow(1000), Metrics: m, Slowlog: slowlog,
	})
	timed := NewTimeoutDispatcher(router, timeout)
	broken := NewBreakerDispatcher(timed, breaker)
	observed := NewObservedDispatcher(broken, m, slowlog, slowThreshold)
	addr := startPipelineDispatcherServer(t, observed, ShardKeyFunc(router.Table), 16, 4)
	return addr, registry, slowlog
}

// pipelineCounter returns one counter selected by all supplied labels, or -1 if
// no sample matches. It intentionally reads the public Prometheus registry, not
// Metrics internals, so these tests cover what operators actually scrape.
func pipelineCounter(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather %s: %v", name, err)
	}
	value := -1.0
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			got := make(map[string]string, len(metric.GetLabel()))
			for _, label := range metric.GetLabel() {
				got[label.GetName()] = label.GetValue()
			}
			matches := true
			for key, want := range labels {
				if got[key] != want {
					matches = false
					break
				}
			}
			if !matches {
				continue
			}
			if value != -1 {
				t.Fatalf("%s has multiple samples matching %v", name, labels)
			}
			value = metric.GetCounter().GetValue()
		}
	}
	return value
}

func assertPipelineCounter(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string, want float64) {
	t.Helper()
	if got := pipelineCounter(t, registry, name, labels); got != want {
		t.Errorf("%s%v = %v, want %v", name, labels, got, want)
	}
}

func TestPipelineWindowObservedTimeoutAndWrongTypeTelemetry(t *testing.T) {
	base := newSyncStore()
	seedPipelineString(t, base, "fast", "ok")
	seedPipelineString(t, base, "timeout", "never-returned")
	seedPipelineString(t, base, "after", "after")
	if _, err := base.EnsureType(context.Background(), "0:wrong", string(meta.TypeList), 1); err != nil {
		t.Fatal(err)
	}
	store := &pipelineTimeoutStore{Store: base, timeoutPK: "0:timeout"}
	const (
		timeout       = 40 * time.Millisecond
		slowThreshold = 10 * time.Millisecond
	)
	addr, registry, slowlog := startObservedPipelineChain(t, store,
		storage.NewCircuitBreaker(1, time.Hour), timeout, slowThreshold)

	cmds := [][]string{
		{"PING"},
		{"GET", "fast"},
		{"GET", "timeout"},
		{"LPUSH", "fast", "x"},
		{"GET", "wrong"},
		{"GET", "after"},
	}
	want := []string{
		"+PONG\r\n",
		"$2\r\nok\r\n",
		"-ERR backend error, retry later\r\n",
		"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
		"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
		"$5\r\nafter\r\n",
	}
	got := runPipeline(t, addr, cmds)
	for i := range cmds {
		if string(got[i]) != want[i] {
			t.Fatalf("reply %d to %q = %q, want %q\nsequence: %q", i, cmds[i], got[i], want[i], cmds)
		}
	}
	// GET wrong fails at the meta type check and must not reach GetString.
	if calls := store.getCalls.Load(); calls != 3 {
		t.Errorf("GetString calls = %d, want 3 (fast, timeout, after)", calls)
	}

	const totals = "redimos_commands_total"
	const errors = "redimos_command_errors_total"
	// runPipeline's PING sentinel is observed too, hence ping=2 in every case.
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "get"}, 4)
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "lpush"}, 1)
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "ping"}, 2)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "get", "error_class": "ERR"}, 1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "get", "error_class": "WRONGTYPE"}, 1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "lpush", "error_class": "WRONGTYPE"}, 1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "get", "error_class": "NOAUTH"}, -1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "lpush", "error_class": "ERR"}, -1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "ping", "error_class": "ERR"}, -1)

	entries := slowlog.Get(-1)
	if len(entries) != 1 {
		t.Fatalf("slowlog entries = %v, want only GET timeout", entries)
	}
	entry := entries[0]
	if entry.Command != "get" || len(entry.Args) != 2 || entry.Args[0] != "GET" || entry.Args[1] != "timeout" {
		t.Fatalf("slowlog entry = %+v, want command get with args [GET timeout]", entry)
	}
	if entry.Duration < slowThreshold {
		t.Fatalf("slowlog duration = %v, below threshold %v", entry.Duration, slowThreshold)
	}
}

func TestPipelineWindowObservedBreakerTelemetry(t *testing.T) {
	base := newSyncStore()
	seedPipelineString(t, base, "fast", "ok")
	store := &pipelineTimeoutStore{Store: base}
	breaker := storage.NewCircuitBreaker(1, time.Hour)
	breaker.Record(true)
	addr, registry, slowlog := startObservedPipelineChain(t, store, breaker, time.Second, time.Hour)

	cmds := [][]string{
		{"GET", "fast"},
		{"PING"}, // breaker-exempt, but still traverses Timeout and Router
		{"LPUSH", "fast", "x"},
		{"GET", "other"},
	}
	want := []string{
		"-ERR backend throttled, retry later\r\n",
		"+PONG\r\n",
		"-ERR backend throttled, retry later\r\n",
		"-ERR backend throttled, retry later\r\n",
	}
	got := runPipeline(t, addr, cmds)
	for i := range cmds {
		if string(got[i]) != want[i] {
			t.Fatalf("reply %d to %q = %q, want %q\nsequence: %q", i, cmds[i], got[i], want[i], cmds)
		}
	}
	if calls := store.getCalls.Load(); calls != 0 {
		t.Errorf("GetString calls = %d, want 0 while the breaker is open", calls)
	}

	const totals = "redimos_commands_total"
	const errors = "redimos_command_errors_total"
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "get"}, 2)
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "lpush"}, 1)
	assertPipelineCounter(t, registry, totals, map[string]string{"command": "ping"}, 2)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "get", "error_class": "ERR"}, 2)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "lpush", "error_class": "ERR"}, 1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "get", "error_class": "WRONGTYPE"}, -1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "lpush", "error_class": "WRONGTYPE"}, -1)
	assertPipelineCounter(t, registry, errors, map[string]string{"command": "ping", "error_class": "ERR"}, -1)
	if entries := slowlog.Get(-1); len(entries) != 0 {
		t.Fatalf("slowlog entries = %v, want none for fast fail-open replies", entries)
	}
}

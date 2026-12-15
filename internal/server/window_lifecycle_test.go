package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tidwall/redcon"
)

const windowTestTimeout = 2 * time.Second

// gatedDispatcher holds each command inside Dispatch until its individual gate is
// released. Start and finish events make admission and completion directly
// observable without relying on scheduler timing.
type gatedDispatcher struct {
	gates    map[string]*sync.Once
	releases map[string]chan struct{}
	started  chan string
	finished chan string

	mu       sync.Mutex
	starts   map[string]int
	finishes map[string]int
}

func newGatedDispatcher(keys []string) *gatedDispatcher {
	d := &gatedDispatcher{
		gates:    make(map[string]*sync.Once, len(keys)),
		releases: make(map[string]chan struct{}, len(keys)),
		started:  make(chan string, len(keys)+1),
		finished: make(chan string, len(keys)+1),
		starts:   make(map[string]int, len(keys)),
		finishes: make(map[string]int, len(keys)),
	}
	for _, key := range keys {
		d.gates[key] = &sync.Once{}
		d.releases[key] = make(chan struct{})
	}
	return d
}

func (d *gatedDispatcher) Dispatch(_ context.Context, c *Conn, args [][]byte) {
	key := string(args[1])
	d.mu.Lock()
	d.starts[key]++
	d.mu.Unlock()
	d.started <- key

	<-d.releases[key]
	c.Redcon().WriteString(key)

	d.mu.Lock()
	d.finishes[key]++
	d.mu.Unlock()
	d.finished <- key
}

func (d *gatedDispatcher) release(keys ...string) {
	for _, key := range keys {
		d.gates[key].Do(func() { close(d.releases[key]) })
	}
}

func (d *gatedDispatcher) releaseAll() {
	for key := range d.releases {
		d.release(key)
	}
}

func (d *gatedDispatcher) waitStarts(t *testing.T, want []string) {
	t.Helper()
	waitGatedEvents(t, d.started, want, "start")
}

func (d *gatedDispatcher) waitFinished(t *testing.T, want []string) {
	t.Helper()
	waitGatedEvents(t, d.finished, want, "finish")
}

func waitGatedEvents(t *testing.T, events <-chan string, want []string, kind string) {
	t.Helper()
	remaining := make(map[string]bool, len(want))
	for _, key := range want {
		remaining[key] = true
	}
	for range want {
		select {
		case key := <-events:
			if !remaining[key] {
				t.Fatalf("unexpected or duplicate %s for %q; waiting for %v", kind, key, remaining)
			}
			delete(remaining, key)
		case <-time.After(windowTestTimeout):
			t.Fatalf("timed out waiting for %s events; missing %v", kind, remaining)
		}
	}
}

// A short bounded observation window is used only for negative assertions. All
// positive state changes in these tests are synchronized with events or replies.
func (d *gatedDispatcher) assertNoStart(t *testing.T, reason string) {
	t.Helper()
	select {
	case key := <-d.started:
		t.Fatalf("%s: command %q entered Dispatch", reason, key)
	case <-time.After(25 * time.Millisecond):
	}
}

func (d *gatedDispatcher) assertExactlyOnce(t *testing.T, keys []string) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.starts) != len(keys) || len(d.finishes) != len(keys) {
		t.Fatalf("dispatch coverage: starts=%v finishes=%v, want exactly %v", d.starts, d.finishes, keys)
	}
	for _, key := range keys {
		if d.starts[key] != 1 || d.finishes[key] != 1 {
			t.Fatalf("command %q: starts=%d finishes=%d, want 1/1", key, d.starts[key], d.finishes[key])
		}
	}
}

// keysOnDistinctShards removes hash collisions from tests that need all commands
// to be runnable at once; it does not weaken the production sharding path.
func keysOnDistinctShards(t *testing.T, count, shards int) []string {
	t.Helper()
	if count > shards {
		t.Fatalf("cannot place %d keys on %d distinct shards", count, shards)
	}
	keys := make([]string, 0, count)
	used := make(map[int]bool, count)
	for i := 0; len(keys) < count; i++ {
		if i > 10000 {
			t.Fatal("could not find keys on distinct shards")
		}
		key := fmt.Sprintf("key-%d", i)
		shard := shardOf([]byte(key), shards)
		if !used[shard] {
			used[shard] = true
			keys = append(keys, key)
		}
	}
	return keys
}

func TestWindowDisconnectCompletesAdmittedExactlyOnce(t *testing.T) {
	const w = 4
	keys := keysOnDistinctShards(t, w, w)
	d := newGatedDispatcher(keys)
	_, addr := startWindowServer(t, d, w, w, 0)
	t.Cleanup(d.releaseAll)
	c, _ := dial(t, addr)

	var buf []byte
	for _, key := range keys {
		buf = append(buf, encode("SLEEP", key, "0")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	d.waitStarts(t, keys)

	// Every admitted command is inside Dispatch when the peer disappears. None
	// may be dropped or executed twice while shutdown discards the failed writes.
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	d.releaseAll()
	d.waitFinished(t, keys)
	d.assertExactlyOnce(t, keys)
	d.assertNoStart(t, "all admitted commands already completed")
}

func TestWindowCloseWithFullWindow(t *testing.T) {
	const w = 3
	keys := keysOnDistinctShards(t, w, w)
	d := newGatedDispatcher(keys)
	s, addr := startWindowServer(t, d, w, w, 0)
	t.Cleanup(d.releaseAll)
	c, _ := dial(t, addr)

	var buf []byte
	for _, key := range keys {
		buf = append(buf, encode("SLEEP", key, "0")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	d.waitStarts(t, keys)

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close with a full window: %v", err)
		}
	case <-time.After(windowTestTimeout):
		t.Fatal("Close blocked on a full window of in-flight dispatches")
	}

	d.releaseAll()
	d.waitFinished(t, keys)
	d.assertExactlyOnce(t, keys)
}

func TestWindowDrainTimeoutRejectsBlockedArrival(t *testing.T) {
	const w = 3
	keys := keysOnDistinctShards(t, w+1, w+1)
	d := newGatedDispatcher(keys)
	s, addr := startWindowServer(t, d, w, w+1, 0)
	t.Cleanup(d.releaseAll)
	c, _ := dial(t, addr)

	var buf []byte
	for _, key := range keys {
		buf = append(buf, encode("SLEEP", key, "0")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	d.waitStarts(t, keys[:w])

	// The extra arrival is blocked on the full window and has not registered as
	// in-flight. Drain must time out rather than wait forever for the gated W.
	drained := make(chan error, 1)
	start := time.Now()
	go func() { drained <- s.Drain(25 * time.Millisecond) }()
	select {
	case err := <-drained:
		if err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
			t.Fatalf("Drain returned after %v, before its timeout path", elapsed)
		}
	case <-time.After(windowTestTimeout):
		t.Fatal("Drain did not honor its timeout with a full blocked window")
	}

	s.mu.RLock()
	closing := s.closing
	s.mu.RUnlock()
	if !closing {
		t.Fatal("Drain returned without leaving the server in closing state")
	}

	// Sliding the window now must not admit the extra arrival: closing is checked
	// after its slot becomes available. The original W still finish exactly once.
	d.releaseAll()
	d.waitFinished(t, keys[:w])
	d.assertNoStart(t, "closing server admitted the arrival blocked behind a full window")
	d.assertExactlyOnce(t, keys[:w])
}

func TestClosingRejectsSerialAndWindowCommands(t *testing.T) {
	var dispatches atomic.Int32
	d := DispatchFunc(func(context.Context, *Conn, [][]byte) {
		dispatches.Add(1)
	})
	s := New(Options{}, d)
	_ = s.Drain(0) // A listener need not be running to enter the closing state.

	cmd := redcon.Command{Args: [][]byte{[]byte("PING")}}
	s.onCommand(newRecorder(nil), cmd)
	if got := dispatches.Load(); got != 0 {
		t.Fatalf("serial path admitted %d commands after closing", got)
	}

	w := &window{s: s, slots: make(chan struct{}, 1)}
	if stop := w.handle(cmd); !stop {
		t.Fatal("window handle did not stop after closing")
	}
	if got := len(w.slots); got != 0 {
		t.Fatalf("rejected window command left %d occupied slots", got)
	}
	if got := dispatches.Load(); got != 0 {
		t.Fatalf("window path admitted %d commands after closing", got)
	}
}

// failingDetachedConn gives the window a deterministic write failure at every
// Flush and an independently controlled command stream. Returning from
// serveWindow proves its reader, workers, and committer have all unwound.
type failingDetachedConn struct {
	writerConn
	commands chan redcon.Command
	flushes  atomic.Int32
	closes   atomic.Int32
}

func newFailingDetachedConn() *failingDetachedConn {
	return &failingDetachedConn{
		writerConn: writerConn{w: redcon.NewWriter(io.Discard)},
		commands:   make(chan redcon.Command, 16),
	}
}

func (c *failingDetachedConn) Detach() redcon.DetachedConn { return c }
func (c *failingDetachedConn) Flush() error {
	c.flushes.Add(1)
	return errors.New("injected write failure")
}
func (c *failingDetachedConn) Close() error {
	c.closes.Add(1)
	return nil
}
func (c *failingDetachedConn) ReadCommand() (redcon.Command, error) {
	cmd, ok := <-c.commands
	if !ok {
		return redcon.Command{}, io.EOF
	}
	return cmd, nil
}

func parseWindowCommand(t *testing.T, args ...string) redcon.Command {
	t.Helper()
	cmd, err := redcon.Parse(encode(args...))
	if err != nil {
		t.Fatalf("parse command: %v", err)
	}
	return cmd
}

func TestWindowWriteFailureExitsWithoutLeak(t *testing.T) {
	const total = 8
	var dispatches atomic.Int32
	d := DispatchFunc(func(_ context.Context, c *Conn, args [][]byte) {
		dispatches.Add(1)
		c.Redcon().WriteString(string(args[1]))
	})
	s := New(Options{
		PipelineWindow: 2,
		PipelineShards: 2,
		ShardKey:       probeShardKey,
	}, d)
	dc := newFailingDetachedConn()
	first := parseWindowCommand(t, "SLEEP", "key-0", "0")
	for i := 1; i < total; i++ {
		dc.commands <- parseWindowCommand(t, "SLEEP", fmt.Sprintf("key-%d", i), "0")
	}
	close(dc.commands)

	returned := make(chan struct{})
	go func() {
		s.serveWindow(context.Background(), dc, newConn(dc, "inst-test"), first)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(windowTestTimeout):
		t.Fatal("serveWindow did not exit after persistent write failures")
	}
	if got := dispatches.Load(); got != total {
		t.Fatalf("dispatched %d commands, want %d", got, total)
	}
	if dc.flushes.Load() == 0 {
		t.Fatal("test did not exercise Flush")
	}
	if got := dc.closes.Load(); got != 1 {
		t.Fatalf("detached connection closed %d times, want 1", got)
	}
}

func TestValidatePipelineBoundaries(t *testing.T) {
	valid := [][2]int{
		{0, 0},
		{0, 1},
		{1, 0},
		{1, 1},
		{MaxPipelineWindow, 0},
		{0, MaxPipelineShards},
		{MaxPipelineWindow, MaxPipelineShards},
	}
	for _, pair := range valid {
		if err := ValidatePipeline("window", pair[0], "shards", pair[1]); err != nil {
			t.Errorf("ValidatePipeline(%d, %d): %v", pair[0], pair[1], err)
		}
	}
	invalid := [][2]int{
		{-1, 1},
		{1, -1},
		{MaxPipelineWindow + 1, 1},
		{1, MaxPipelineShards + 1},
	}
	for _, pair := range invalid {
		if err := ValidatePipeline("window", pair[0], "shards", pair[1]); err == nil {
			t.Errorf("ValidatePipeline(%d, %d) succeeded, want an error", pair[0], pair[1])
		}
	}
}

func startWindowOptionsServer(t *testing.T, d Dispatcher, opts Options) (*Server, string) {
	t.Helper()
	opts.Addr = "127.0.0.1:0"
	s := New(opts, d)
	sig := make(chan error, 1)
	go func() { _ = s.ListenServeAndSignal(sig) }()
	if err := <-sig; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, s.Addr().String()
}

func TestWindowEnablementBoundaries(t *testing.T) {
	tests := []struct {
		name       string
		window     int
		shards     int
		withKey    bool
		wantWindow bool
	}{
		{name: "both zero", window: 0, shards: 0, withKey: true},
		{name: "zero window", window: 0, shards: 2, withKey: true},
		{name: "zero shards", window: 2, shards: 0, withKey: true},
		{name: "nil shard key", window: 2, shards: 2, withKey: false},
		{name: "one window one shard", window: 1, shards: 1, withKey: true, wantWindow: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var classified atomic.Int32
			d := DispatchFunc(func(_ context.Context, c *Conn, args [][]byte) {
				c.Redcon().WriteString(string(args[1]))
			})
			opts := Options{PipelineWindow: tt.window, PipelineShards: tt.shards}
			if tt.withKey {
				opts.ShardKey = func([][]byte) ([]byte, bool) {
					classified.Add(1)
					return nil, false
				}
			}
			s, addr := startWindowOptionsServer(t, d, opts)
			if got := s.windowEnabled(); got != tt.wantWindow {
				t.Fatalf("windowEnabled() = %v, want %v", got, tt.wantWindow)
			}
			c, r := dial(t, addr)

			var buf []byte
			for i := 0; i < 3; i++ {
				buf = append(buf, encode("CMD", fmt.Sprintf("reply-%d", i))...)
			}
			if _, err := c.Write(buf); err != nil {
				t.Fatal(err)
			}
			got := readLines(t, r, 3)
			for i, line := range got {
				if want := fmt.Sprintf("+reply-%d", i); line != want {
					t.Fatalf("reply %d = %q, want %q", i, line, want)
				}
			}
			wantCalls := int32(0)
			if tt.wantWindow {
				wantCalls = 3
			}
			if got := classified.Load(); got != wantCalls {
				t.Fatalf("ShardKey called %d times, want %d (window enabled=%v)", got, wantCalls, tt.wantWindow)
			}
		})
	}
}

func TestWindowModeSwitchIsSticky(t *testing.T) {
	var mu sync.Mutex
	var classified []string
	d := DispatchFunc(func(_ context.Context, c *Conn, args [][]byte) {
		c.Redcon().WriteString(string(args[1]))
	})
	opts := Options{
		PipelineWindow: 2,
		PipelineShards: 1,
		ShardKey: func(args [][]byte) ([]byte, bool) {
			mu.Lock()
			classified = append(classified, string(args[1]))
			mu.Unlock()
			return nil, false // barriers keep this test focused on mode selection
		},
	}
	_, addr := startWindowOptionsServer(t, d, opts)
	c, r := dial(t, addr)

	// A one-command round trip starts serial. A later pipeline switches the same
	// connection to window mode, and later one-command round trips stay there.
	if _, err := c.Write(encode("CMD", "serial")); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, r, 1)[0]; got != "+serial" {
		t.Fatalf("serial reply = %q", got)
	}
	if _, err := c.Write(append(encode("CMD", "pipe-a"), encode("CMD", "pipe-b")...)); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, r, 2); got[0] != "+pipe-a" || got[1] != "+pipe-b" {
		t.Fatalf("pipeline replies = %q", got)
	}
	if _, err := c.Write(encode("CMD", "after")); err != nil {
		t.Fatal(err)
	}
	if got := readLines(t, r, 1)[0]; got != "+after" {
		t.Fatalf("post-switch reply = %q", got)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{"pipe-a", "pipe-b", "after"}
	if len(classified) != len(want) {
		t.Fatalf("ShardKey calls = %q, want %q", classified, want)
	}
	for i := range want {
		if classified[i] != want[i] {
			t.Fatalf("ShardKey calls = %q, want %q", classified, want)
		}
	}
}

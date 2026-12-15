package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tidwall/redcon"
)

// --- recorder / fork ---------------------------------------------------------

func TestRecorderMatchesRedconWriter(t *testing.T) {
	cases := []func(redcon.Conn){
		func(c redcon.Conn) { c.WriteString("OK") },
		func(c redcon.Conn) { c.WriteError("ERR boom") },
		func(c redcon.Conn) { c.WriteBulk([]byte("a\r\nb")) },
		func(c redcon.Conn) { c.WriteBulkString("hello") },
		func(c redcon.Conn) { c.WriteInt(-7) },
		func(c redcon.Conn) { c.WriteInt64(1 << 40) },
		func(c redcon.Conn) { c.WriteUint64(1 << 63) },
		func(c redcon.Conn) { c.WriteArray(2); c.WriteNull(); c.WriteBulkString("x") },
		func(c redcon.Conn) { c.WriteRaw([]byte("+raw\r\n")) },
		func(c redcon.Conn) { c.WriteAny([]interface{}{"a", 1, nil}) },
	}
	for i, write := range cases {
		var want bytes.Buffer
		ref := redcon.NewWriter(&want)
		write(writerConn{ref})
		_ = ref.Flush()

		rec := newRecorder(nil)
		write(rec)
		if got := rec.bytes(); !bytes.Equal(got, want.Bytes()) {
			t.Errorf("case %d: recorder wrote %q, redcon wrote %q", i, got, want.Bytes())
		}
	}

	rec := newRecorder(nil)
	if err := rec.Close(); err != nil || !rec.closeReq {
		t.Fatalf("Close: err=%v closeReq=%v", err, rec.closeReq)
	}
}

// writerConn adapts a bare redcon.Writer to redcon.Conn for the reference output.
type writerConn struct{ w *redcon.Writer }

func (c writerConn) RemoteAddr() string             { return "" }
func (c writerConn) Close() error                   { return nil }
func (c writerConn) WriteError(msg string)          { c.w.WriteError(msg) }
func (c writerConn) WriteString(str string)         { c.w.WriteString(str) }
func (c writerConn) WriteBulk(bulk []byte)          { c.w.WriteBulk(bulk) }
func (c writerConn) WriteBulkString(bulk string)    { c.w.WriteBulkString(bulk) }
func (c writerConn) WriteInt(num int)               { c.w.WriteInt(num) }
func (c writerConn) WriteInt64(num int64)           { c.w.WriteInt64(num) }
func (c writerConn) WriteUint64(num uint64)         { c.w.WriteUint64(num) }
func (c writerConn) WriteArray(count int)           { c.w.WriteArray(count) }
func (c writerConn) WriteNull()                     { c.w.WriteNull() }
func (c writerConn) WriteRaw(data []byte)           { c.w.WriteRaw(data) }
func (c writerConn) WriteAny(v interface{})         { c.w.WriteAny(v) }
func (c writerConn) Context() interface{}           { return nil }
func (c writerConn) SetContext(interface{})         {}
func (c writerConn) SetReadBuffer(int)              {}
func (c writerConn) Detach() redcon.DetachedConn    { return nil }
func (c writerConn) ReadPipeline() []redcon.Command { return nil }
func (c writerConn) PeekPipeline() []redcon.Command { return nil }
func (c writerConn) NetConn() net.Conn              { return nil }

func TestForkIsolatesStateAndAdoptCopiesBack(t *testing.T) {
	master := newConn(nil, "inst-x")
	master.SetDB(3)
	master.SetAuthed(true)

	a := master.fork(newRecorder(nil))
	b := master.fork(newRecorder(nil))
	if a.DB() != 3 || !a.Authed() || a.InstID() != "inst-x" {
		t.Fatalf("fork did not copy state: db=%d authed=%v inst=%q", a.DB(), a.Authed(), a.InstID())
	}

	a.Redcon().WriteError("WRONGTYPE nope")
	if !a.Errored() || a.ErrorClass() != "WRONGTYPE" {
		t.Fatalf("fork a: errored=%v class=%q", a.Errored(), a.ErrorClass())
	}
	if b.Errored() || master.Errored() {
		t.Fatal("an error on one fork leaked into another Conn")
	}

	b.SetDB(5)
	b.SetAuthed(false)
	if master.DB() != 3 {
		t.Fatal("fork changed the master before adopt")
	}
	master.adopt(b)
	if master.DB() != 5 || master.Authed() {
		t.Fatalf("adopt: db=%d authed=%v", master.DB(), master.Authed())
	}
}

// --- window executor ---------------------------------------------------------

// probe is a fake dispatcher:
//
//	SLEEP <key> <ms>  shardable; sleeps, replies +<n> where n is its arrival index
//	BAR <tag>         barrier; replies +<n>
//	QUIT              barrier; replies +OK and closes
//
// It records every command's start/end and the per-key and total concurrency.
type probe struct {
	mu       sync.Mutex
	seq      int
	inflight int
	maxIn    int
	perKey   map[string]int
	maxKey   int
	spans    map[int][2]time.Time
	barrier  map[int]bool
	names    map[int]string
}

func newProbe() *probe {
	return &probe{
		perKey:  map[string]int{},
		spans:   map[int][2]time.Time{},
		barrier: map[int]bool{},
		names:   map[int]string{},
	}
}

func probeShardKey(args [][]byte) ([]byte, bool) {
	if strings.EqualFold(string(args[0]), "SLEEP") && len(args) == 3 {
		return args[1], true
	}
	return nil, false
}

func (p *probe) Dispatch(_ context.Context, c *Conn, args [][]byte) {
	name := strings.ToUpper(string(args[0]))
	if name == "QUIT" {
		c.Redcon().WriteString("OK")
		_ = c.Redcon().Close()
		return
	}
	key := ""
	label := name
	var ms int
	if name == "SLEEP" {
		key = string(args[1])
		label = key
		ms, _ = strconv.Atoi(string(args[2]))
	} else if len(args) > 1 {
		label = name + ":" + string(args[1])
	}

	p.mu.Lock()
	n := p.seq
	p.seq++
	p.inflight++
	if p.inflight > p.maxIn {
		p.maxIn = p.inflight
	}
	if key != "" {
		p.perKey[key]++
		if p.perKey[key] > p.maxKey {
			p.maxKey = p.perKey[key]
		}
	}
	p.barrier[n] = name != "SLEEP"
	p.names[n] = label
	start := time.Now()
	p.mu.Unlock()

	time.Sleep(time.Duration(ms) * time.Millisecond)

	p.mu.Lock()
	p.inflight--
	if key != "" {
		p.perKey[key]--
	}
	p.spans[n] = [2]time.Time{start, time.Now()}
	p.mu.Unlock()
	c.Redcon().WriteString(strconv.Itoa(n))
}

func startWindowServer(t *testing.T, d Dispatcher, window, shards, maxBytes int) (*Server, string) {
	t.Helper()
	opts := Options{Addr: "127.0.0.1:0", MaxCommandBytes: maxBytes}
	if window > 0 {
		opts.PipelineWindow, opts.PipelineShards, opts.ShardKey = window, shards, probeShardKey
	}
	s := New(opts, d)
	sig := make(chan error, 1)
	go func() { _ = s.ListenServeAndSignal(sig) }()
	if err := <-sig; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, s.Addr().String()
}

func encode(args ...string) []byte {
	var b []byte
	b = redcon.AppendArray(b, len(args))
	for _, a := range args {
		b = redcon.AppendBulkString(b, a)
	}
	return b
}

// readLines reads n RESP simple-string/error lines.
func readLines(t *testing.T, r *bufio.Reader, n int) []string {
	t.Helper()
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("reading reply %d/%d: %v (got %q)", i+1, n, err, out)
		}
		out = append(out, strings.TrimRight(line, "\r\n"))
	}
	return out
}

func dial(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(20 * time.Second))
	return c, bufio.NewReader(c)
}

func TestWindowOrderAndPerKeySerial(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	c, r := dial(t, addr)

	// 40 commands over 10 keys: each key appears 4 times.
	var buf []byte
	const n = 40
	for i := 0; i < n; i++ {
		buf = append(buf, encode("SLEEP", fmt.Sprintf("k%d", i%10), "5")...)
	}
	start := time.Now()
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, r, n)
	elapsed := time.Since(start)

	// Replies come back in arrival order: reply i belongs to command i. The probe
	// numbers commands by start order, so map that back through the keys: command i
	// is the (i/10)-th command on key i%10, and per-key order must be preserved.
	seenPerKey := map[int][]int{}
	for i, line := range got {
		if !strings.HasPrefix(line, "+") {
			t.Fatalf("reply %d = %q", i, line)
		}
		startIdx, _ := strconv.Atoi(line[1:])
		seenPerKey[i%10] = append(seenPerKey[i%10], startIdx)
	}
	for k, starts := range seenPerKey {
		for j := 1; j < len(starts); j++ {
			if starts[j] <= starts[j-1] {
				t.Fatalf("key k%d: commands started out of order %v", k, starts)
			}
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.maxKey != 1 {
		t.Fatalf("same-key concurrency = %d, want 1", p.maxKey)
	}
	if p.maxIn < 2 {
		t.Fatalf("no concurrency across keys (max in flight %d)", p.maxIn)
	}
	if serial := time.Duration(n) * 5 * time.Millisecond; elapsed >= serial {
		t.Fatalf("pipeline took %v, serial would take %v", elapsed, serial)
	}
}

func TestWindowBarrierIsolation(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	c, r := dial(t, addr)

	var buf []byte
	for i := 0; i < 6; i++ {
		buf = append(buf, encode("SLEEP", fmt.Sprintf("a%d", i), "10")...)
	}
	buf = append(buf, encode("BAR", "x")...)
	for i := 0; i < 6; i++ {
		buf = append(buf, encode("SLEEP", fmt.Sprintf("b%d", i), "10")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	readLines(t, r, 13)

	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.spans) != 13 {
		t.Fatalf("completed %d commands, want 13", len(p.spans))
	}
	byName := make(map[string][2]time.Time, len(p.spans))
	for n, name := range p.names {
		sp, ok := p.spans[n]
		if !ok {
			t.Fatalf("command %s started but has no completion span", name)
		}
		byName[name] = sp
	}
	bar, ok := byName["BAR:x"]
	if !ok {
		t.Fatal("barrier did not run")
	}
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("a%d", i)
		sp, ok := byName[name]
		if !ok {
			t.Fatalf("pre-barrier command %s did not run", name)
		}
		if sp[1].After(bar[0]) {
			t.Fatalf("pre-barrier command %s ended at %v, after BAR started at %v", name, sp[1], bar[0])
		}
	}
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("b%d", i)
		sp, ok := byName[name]
		if !ok {
			t.Fatalf("post-barrier command %s did not run", name)
		}
		if sp[0].Before(bar[1]) {
			t.Fatalf("post-barrier command %s started at %v, before BAR ended at %v", name, sp[0], bar[1])
		}
	}
}

func TestWindowHeadCommitsEarly(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	c, r := dial(t, addr)

	start := time.Now()
	buf := append(encode("SLEEP", "fast", "1"), encode("SLEEP", "slow", "500")...)
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	readLines(t, r, 1)
	if first := time.Since(start); first > 300*time.Millisecond {
		t.Fatalf("head reply took %v; it waited for the slow command", first)
	}
	readLines(t, r, 1)
}

func TestWindowBackpressure(t *testing.T) {
	const w = 4
	const extra = 2
	keys := keysOnDistinctShards(t, w+extra, w+extra)
	d := newGatedDispatcher(keys)
	_, addr := startWindowServer(t, d, w, w+extra, 0)
	t.Cleanup(d.releaseAll)
	c, r := dial(t, addr)

	var buf []byte
	for _, key := range keys {
		buf = append(buf, encode("SLEEP", key, "0")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}

	// Exactly the first W arrivals occupy the full window. The (W+1)-th command
	// is already in the same client write, but cannot even enter Dispatch.
	d.waitStarts(t, keys[:w])
	d.assertNoStart(t, "window full")

	// Committing the head releases one slot, not all W slots. The next arrival
	// starts, while the command behind it remains excluded from Dispatch.
	d.release(keys[0])
	if got := readLines(t, r, 1)[0]; got != "+"+keys[0] {
		t.Fatalf("head reply = %q, want +%s", got, keys[0])
	}
	d.waitStarts(t, keys[w:w+1])
	d.assertNoStart(t, "one committed head must restore exactly one slot")

	d.releaseAll()
	got := readLines(t, r, len(keys)-1)
	for i, line := range got {
		if want := "+" + keys[i+1]; line != want {
			t.Fatalf("reply %d = %q, want %q", i+1, line, want)
		}
	}
	d.waitFinished(t, keys)
	d.assertExactlyOnce(t, keys)
}

func TestWindowAcrossReadsAndMaxBytes(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 40)
	c, r := dial(t, addr)

	big := encode("SLEEP", "k1", strings.Repeat("9", 40))
	first := append(encode("SLEEP", "k0", "1"), big...)
	if _, err := c.Write(first); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // second write arrives in a later read
	if _, err := c.Write(append(encode("BAR", "x"), encode("SLEEP", "k3", "1")...)); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, r, 4)
	if got[1] != "-ERR command exceeds the configured maximum size" {
		t.Fatalf("reply 1 = %q, want the size error", got[1])
	}
	for _, i := range []int{0, 2, 3} {
		if !strings.HasPrefix(got[i], "+") {
			t.Fatalf("reply %d = %q", i, got[i])
		}
	}
}

func TestWindowQuitMidPipeline(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	c, r := dial(t, addr)

	buf := append(encode("SLEEP", "a", "20"), encode("QUIT")...)
	buf = append(buf, encode("SLEEP", "b", "1")...)
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, r, 2)
	if got[1] != "+OK" {
		t.Fatalf("replies %q, want +OK second", got)
	}
	if rest, err := io.ReadAll(r); err != nil || len(rest) != 0 {
		t.Fatalf("after QUIT: %q, %v; want EOF", rest, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seq != 1 {
		t.Fatalf("%d commands ran, want only the one before QUIT", p.seq)
	}
}

func TestWindowProtocolError(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	c, r := dial(t, addr)

	// A protocol error inside the same read fails that whole read in redcon (serial
	// mode replies only the error too), so send the bad bytes in a later read while
	// a command is still running: its reply must come first.
	if _, err := c.Write(append(encode("SLEEP", "a", "200"), encode("SLEEP", "b", "1")...)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := c.Write([]byte("*1\r\n$x\r\n")); err != nil {
		t.Fatal(err)
	}
	got := readLines(t, r, 3)
	if !strings.HasPrefix(got[0], "+") || !strings.HasPrefix(got[1], "+") {
		t.Fatalf("replies before the protocol error: %q", got[:2])
	}
	if !strings.HasPrefix(got[2], "-ERR Protocol error: ") {
		t.Fatalf("reply 3 = %q, want a protocol error", got[2])
	}
}

func TestWindowDisconnectNoLeak(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 64, 8, 0)
	base := runtime.NumGoroutine()

	for i := 0; i < 5; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		var buf []byte
		for j := 0; j < 20; j++ {
			buf = append(buf, encode("SLEEP", fmt.Sprintf("k%d", j), "20")...)
		}
		_, _ = c.Write(buf)
		time.Sleep(5 * time.Millisecond)
		_ = c.Close() // disconnect with commands in flight
	}

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base+2 {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines: %d before, %d after disconnects", base, runtime.NumGoroutine())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestWindowDrainWaitsForInflight(t *testing.T) {
	p := newProbe()
	s, addr := startWindowServer(t, p, 64, 8, 0)
	c, _ := dial(t, addr)

	buf := append(encode("SLEEP", "a", "300"), encode("SLEEP", "b", "300")...)
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	_ = s.Drain(5 * time.Second)
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Fatalf("Drain returned after %v, before the in-flight commands finished", d)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.spans) != 2 {
		t.Fatalf("%d commands finished, want 2", len(p.spans))
	}
}

func TestWindowNotUsedForSingleCommands(t *testing.T) {
	var windowed []bool
	var mu sync.Mutex
	d := DispatchFunc(func(_ context.Context, c *Conn, _ [][]byte) {
		mu.Lock()
		windowed = append(windowed, c.Windowed())
		mu.Unlock()
		c.Redcon().WriteString("OK")
	})
	_, addr := startWindowServer(t, d, 64, 8, 0)
	c, r := dial(t, addr)
	for i := 0; i < 3; i++ {
		if _, err := c.Write(encode("SLEEP", "k", "0")); err != nil {
			t.Fatal(err)
		}
		readLines(t, r, 1)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, w := range windowed {
		if w {
			t.Fatalf("command %d ran in window mode on a non-pipelining connection", i)
		}
	}
}

func TestWindowDisabledIsSerial(t *testing.T) {
	p := newProbe()
	_, addr := startWindowServer(t, p, 0, 0, 0)
	c, r := dial(t, addr)
	var buf []byte
	for i := 0; i < 8; i++ {
		buf = append(buf, encode("SLEEP", fmt.Sprintf("k%d", i), "5")...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	readLines(t, r, 8)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.maxIn != 1 {
		t.Fatalf("max in flight %d with window mode disabled, want 1", p.maxIn)
	}
}

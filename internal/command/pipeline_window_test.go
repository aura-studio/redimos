package command

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aura-studio/redimos/v2/internal/server"
	"github.com/aura-studio/redimos/v2/internal/storage"
	"github.com/tidwall/redcon"
)

// End-to-end check of pipeline-window mode: the same command sequence, sent as one
// pipeline, must produce byte-identical replies on a serial server and on a
// windowed server, each starting from an empty store.

func startPipelineServer(t *testing.T, store storage.Store, window, shards int) string {
	t.Helper()
	return startPipelineServerWithConfig(t, Config{MultiDB: true}, store, window, shards)
}

func startPipelineServerWithConfig(t *testing.T, cfg Config, store storage.Store, window, shards int) string {
	t.Helper()
	r := NewRouterWithStorage(cfg, Storage{Store: store, Now: fixedNow(1000)})
	return startPipelineDispatcherServer(t, r, ShardKeyFunc(r.Table), window, shards)
}

func startPipelineDispatcherServer(t *testing.T, d server.Dispatcher, shardKey func([][]byte) ([]byte, bool), window, shards int) string {
	t.Helper()
	opts := server.Options{Addr: "127.0.0.1:0"}
	if window > 0 {
		opts.PipelineWindow, opts.PipelineShards, opts.ShardKey = window, shards, shardKey
	}
	s := server.New(opts, d)
	sig := make(chan error, 1)
	go func() { _ = s.ListenServeAndSignal(sig) }()
	if err := <-sig; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.Addr().String()
}

func encodeCmd(args []string) []byte {
	b := redcon.AppendArray(nil, len(args))
	for _, a := range args {
		b = redcon.AppendBulkString(b, a)
	}
	return b
}

// readRESP reads exactly one top-level RESP2 value and returns its raw bytes.
func readRESP(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	out := append([]byte(nil), line...)
	body := strings.TrimRight(string(line[1:]), "\r\n")
	switch line[0] {
	case '+', '-', ':':
		return out, nil
	case '$':
		n, _ := strconv.Atoi(body)
		if n < 0 {
			return out, nil
		}
		buf := make([]byte, n+2)
		if _, err := ioReadFull(r, buf); err != nil {
			return nil, err
		}
		return append(out, buf...), nil
	case '*':
		n, _ := strconv.Atoi(body)
		for i := 0; i < n; i++ {
			el, err := readRESP(r)
			if err != nil {
				return nil, err
			}
			out = append(out, el...)
		}
		return out, nil
	}
	return nil, fmt.Errorf("unexpected RESP type %q", line[0])
}

func ioReadFull(r *bufio.Reader, buf []byte) (int, error) {
	n := 0
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// runPipeline sends cmds as one write and returns each reply's raw bytes. A trailing
// QUIT ends the connection after its own reply. Otherwise a PING sentinel proves that
// the next reply is PONG, so an extra reply from any command cannot go unnoticed.
func runPipeline(t *testing.T, addr string, cmds [][]string) [][]byte {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))

	sentinel := true
	var buf []byte
	for _, cmd := range cmds {
		buf = append(buf, encodeCmd(cmd)...)
		if len(cmd) > 0 && strings.EqualFold(cmd[0], "QUIT") {
			sentinel = false
		}
	}
	if sentinel {
		buf = append(buf, encodeCmd([]string{"PING"})...)
	}
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(c)
	out := make([][]byte, 0, len(cmds))
	for i := range cmds {
		v, err := readRESP(r)
		if err != nil {
			t.Fatalf("reply %d (%q): %v", i, cmds[i], err)
		}
		out = append(out, v)
	}
	if sentinel {
		v, err := readRESP(r)
		if err != nil {
			t.Fatalf("PING sentinel after %q: %v", cmds, err)
		}
		if !bytes.Equal(v, []byte("+PONG\r\n")) {
			t.Fatalf("reply after %q = %q, want PING sentinel +PONG (an earlier command wrote an extra reply)", cmds, v)
		}
	}
	return out
}

// genPipeline builds a random command sequence over a few keys, mixing shardable
// commands, barriers, errors and SELECT. Commands whose reply is not deterministic
// for a fixed state (SPOP, SRANDMEMBER, unordered whole-collection reads) are
// excluded: they would differ between any two runs, serial or not.
func genPipeline(rng *rand.Rand, n int) [][]string {
	keys := []string{"a", "b", "c", "d", "e", "f"}
	k := func() string { return keys[rng.Intn(len(keys))] }
	v := func() string { return strconv.Itoa(rng.Intn(5)) }
	gens := []func() []string{
		func() []string { return []string{"SET", k(), v()} },
		func() []string { return []string{"SET", k(), v(), "EX", "100"} },
		func() []string { return []string{"SET", k(), v(), "NX"} },
		func() []string { return []string{"GET", k()} },
		func() []string { return []string{"INCR", k()} },
		func() []string { return []string{"INCRBY", k(), v()} },
		func() []string { return []string{"APPEND", k(), v()} },
		func() []string { return []string{"STRLEN", k()} },
		func() []string { return []string{"HSET", k(), "f" + v(), v()} },
		func() []string { return []string{"HGET", k(), "f" + v()} },
		func() []string { return []string{"HLEN", k()} },
		func() []string { return []string{"HINCRBY", k(), "f" + v(), "1"} },
		func() []string { return []string{"LPUSH", k(), v()} },
		func() []string { return []string{"RPUSH", k(), v()} },
		func() []string { return []string{"LRANGE", k(), "0", "-1"} },
		func() []string { return []string{"LPOP", k()} },
		func() []string { return []string{"SADD", k(), v()} },
		func() []string { return []string{"SISMEMBER", k(), v()} },
		func() []string { return []string{"SCARD", k()} },
		func() []string { return []string{"ZADD", k(), v(), "m" + v()} },
		func() []string { return []string{"ZRANGE", k(), "0", "-1", "WITHSCORES"} },
		func() []string { return []string{"ZSCORE", k(), "m" + v()} },
		func() []string { return []string{"EXPIRE", k(), "50"} },
		func() []string { return []string{"TTL", k()} },
		func() []string { return []string{"PERSIST", k()} },
		func() []string { return []string{"TYPE", k()} },
		func() []string { return []string{"DEL", k()} },
		func() []string { return []string{"EXISTS", k()} },
		// barriers
		func() []string { return []string{"DEL", k(), k()} },
		func() []string { return []string{"MGET", k(), k()} },
		func() []string { return []string{"MSET", k(), v(), k(), v()} },
		func() []string { return []string{"RENAME", k(), k()} },
		func() []string { return []string{"SELECT", strconv.Itoa(rng.Intn(3))} },
		func() []string { return []string{"PING"} },
		func() []string { return []string{"ECHO", v()} },
		// errors in their serial position
		func() []string { return []string{"GET"} },
		func() []string { return []string{"GET", k(), "extra"} },
		func() []string { return []string{"SET", k(), v(), "BOGUS"} },
		func() []string { return []string{"NOSUCHCMD", k()} },
	}
	cmds := make([][]string, 0, n+1)
	for i := 0; i < n; i++ {
		cmds = append(cmds, gens[rng.Intn(len(gens))]())
	}
	if rng.Intn(4) == 0 {
		cmds = append(cmds, []string{"QUIT"})
	}
	return cmds
}

func TestPipelineWindowMatchesSerial(t *testing.T) {
	const iterations = 60
	const seed int64 = 0x5eed5eed
	rng := rand.New(rand.NewSource(seed))
	for it := 0; it < iterations; it++ {
		cmds := genPipeline(rng, 20+rng.Intn(60))
		t.Run(fmt.Sprintf("iteration-%02d", it), func(t *testing.T) {
			// Log before starting either server: transport and reply failures, not just
			// mismatches, must identify the exact reproducible input.
			t.Logf("seed=%d iteration=%d sequence=%q", seed, it, cmds)

			serial := runPipeline(t, startPipelineServer(t, newSyncStore(), 0, 0), cmds)
			windowed := runPipeline(t, startPipelineServer(t, newSyncStore(), 8, 4), cmds)

			for i := range cmds {
				if !bytes.Equal(serial[i], windowed[i]) {
					t.Fatalf("seed %d iteration %d: reply %d to %q differs\nserial:   %q\nwindowed: %q\nsequence: %q",
						seed, it, i, cmds[i], serial[i], windowed[i], cmds)
				}
			}
		})
	}
}

// assertPipelineSequence checks a fixed sequence against both the real serial and
// windowed Router paths, then pins every expected reply. The factory gives each
// server an independent empty store.
func assertPipelineSequence(t *testing.T, cfg Config, storeFactory func() storage.Store, cmds [][]string, want []string) {
	t.Helper()
	if len(want) != len(cmds) {
		t.Fatalf("test has %d commands but %d expected replies", len(cmds), len(want))
	}
	t.Logf("sequence=%q", cmds)
	replies := []struct {
		mode string
		got  [][]byte
	}{
		{mode: "serial", got: runPipeline(t, startPipelineServerWithConfig(t, cfg, storeFactory(), 0, 0), cmds)},
		{mode: "windowed", got: runPipeline(t, startPipelineServerWithConfig(t, cfg, storeFactory(), 8, 4), cmds)},
	}
	for i, cmd := range cmds {
		if !bytes.Equal(replies[0].got[i], replies[1].got[i]) {
			t.Fatalf("reply %d to %q differs\nserial:   %q\nwindowed: %q\nsequence: %q",
				i, cmd, replies[0].got[i], replies[1].got[i], cmds)
		}
		for _, got := range replies {
			if string(got.got[i]) != want[i] {
				t.Fatalf("%s reply %d to %q = %q, want %q\nsequence: %q",
					got.mode, i, cmd, got.got[i], want[i], cmds)
			}
		}
	}
}

func deterministicPipelineStore() storage.Store {
	return slowStore{Store: newSyncStore(), delay: 2 * time.Millisecond}
}

func TestPipelineWindowMultiKeyBarrierClassification(t *testing.T) {
	r := NewRouterWithStorage(Config{MultiDB: true}, Storage{Store: newSyncStore(), Now: fixedNow(1000)})
	shardKey := ShardKeyFunc(r.Table)
	for _, args := range [][][]byte{
		bargs("BITOP", "OR", "dest", "a", "b"),
		bargs("SMOVE", "src", "dst", "member"),
		bargs("RPOPLPUSH", "src", "dst"),
		bargs("GEORADIUS", "geo", "15", "37", "200", "km", "STORE", "dest"),
		bargs("GEORADIUSBYMEMBER", "geo", "member", "200", "km", "STORE", "dest"),
	} {
		if key, ok := shardKey(args); ok {
			t.Errorf("%q classified as shardable on %q, want barrier", args, key)
		}
	}
}

func TestPipelineWindowMultiKeyBarrierSequences(t *testing.T) {
	probe := NewRouterWithStorage(Config{MultiDB: true}, Storage{Store: newSyncStore(), Now: fixedNow(1000)})
	tests := []struct {
		name    string
		command string
		cmds    [][]string
		want    []string
	}{
		{
			name:    "BITOP",
			command: "BITOP",
			cmds: [][]string{
				{"SET", "bit-a", "\x01"},
				{"SET", "bit-b", "\x03"},
				{"BITOP", "OR", "bit-dest", "bit-a", "bit-b"},
				{"GET", "bit-dest"},
				{"SET", "bit-a", "\x00"}, // slow command after the first barrier
				{"BITOP", "AND", "bit-dest", "bit-a", "bit-b"},
				{"GET", "bit-dest"},
			},
			want: []string{
				"+OK\r\n", "+OK\r\n", ":1\r\n", "$1\r\n\x03\r\n",
				"+OK\r\n", ":1\r\n", "$1\r\n\x00\r\n",
			},
		},
		{
			name:    "SMOVE",
			command: "SMOVE",
			cmds: [][]string{
				{"SADD", "sm-src", "a", "b"},
				{"SADD", "sm-dst", "z"},
				{"SMOVE", "sm-src", "sm-dst", "a"},
				{"SISMEMBER", "sm-src", "a"},
				{"SISMEMBER", "sm-dst", "a"},
				{"SADD", "sm-src", "c"}, // slow command after the first barrier
				{"SMOVE", "sm-src", "sm-dst", "b"},
				{"SISMEMBER", "sm-src", "b"},
				{"SISMEMBER", "sm-dst", "b"},
			},
			want: []string{
				":2\r\n", ":1\r\n", ":1\r\n", ":0\r\n", ":1\r\n",
				":1\r\n", ":1\r\n", ":0\r\n", ":1\r\n",
			},
		},
		{
			name:    "RPOPLPUSH",
			command: "RPOPLPUSH",
			cmds: [][]string{
				{"RPUSH", "rp-src", "a", "b", "c"},
				{"RPUSH", "rp-dst", "x", "y"},
				{"RPOPLPUSH", "rp-src", "rp-dst"},
				{"LRANGE", "rp-src", "0", "-1"},
				{"LRANGE", "rp-dst", "0", "-1"},
				{"RPUSH", "rp-src", "d"}, // slow command after the first barrier
				{"RPOPLPUSH", "rp-src", "rp-dst"},
				{"LRANGE", "rp-src", "0", "-1"},
				{"LRANGE", "rp-dst", "0", "-1"},
			},
			want: []string{
				":3\r\n", ":2\r\n", "$1\r\nc\r\n",
				"*2\r\n$1\r\na\r\n$1\r\nb\r\n",
				"*3\r\n$1\r\nc\r\n$1\r\nx\r\n$1\r\ny\r\n",
				":3\r\n", "$1\r\nd\r\n",
				"*2\r\n$1\r\na\r\n$1\r\nb\r\n",
				"*4\r\n$1\r\nd\r\n$1\r\nc\r\n$1\r\nx\r\n$1\r\ny\r\n",
			},
		},
		{
			name:    "GEORADIUS STORE",
			command: "GEORADIUS",
			cmds: [][]string{
				{"GEOADD", "geo-src", "13.361389", "38.115556", "palermo", "15.087269", "37.502669", "catania"},
				{"GEORADIUS", "geo-src", "15", "37", "200", "km", "STORE", "geo-dest"},
				{"ZCARD", "geo-dest"},
				{"GEOADD", "geo-src", "2.349", "48.853", "paris"}, // slow command after the first barrier
				{"GEORADIUS", "geo-src", "2.349", "48.853", "200", "km", "STORE", "geo-dest"},
				{"ZCARD", "geo-dest"},
				{"ZSCORE", "geo-dest", "palermo"},
				{"ZRANK", "geo-dest", "paris"},
			},
			want: []string{
				":2\r\n", ":2\r\n", ":2\r\n", ":1\r\n",
				":1\r\n", ":1\r\n", "$-1\r\n", ":0\r\n",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, ok := probe.Table.Lookup(tc.command); !ok {
				// The classification matrix above still covers an unregistered command;
				// do not turn its expected unknown-command reply into an execution test.
				t.Skipf("%s is not registered", tc.command)
			}
			assertPipelineSequence(t, Config{MultiDB: true}, deterministicPipelineStore, tc.cmds, tc.want)
		})
	}
}

func TestPipelineWindowConnectionStateMatchesSerial(t *testing.T) {
	const (
		noauth         = "-NOAUTH Authentication required.\r\n"
		invalidPass    = "-ERR invalid password\r\n"
		invalidDBIndex = "-ERR invalid DB index\r\n"
	)
	tests := []struct {
		name string
		cfg  Config
		cmds [][]string
		want []string
	}{
		{
			name: "AUTH success failure and NOAUTH",
			cfg:  Config{RequirePass: "s3cret", MultiDB: true},
			cmds: [][]string{
				{"GET", "auth-before"},
				{"AUTH", "wrong"},
				{"PING"},
				{"AUTH", "s3cret"},
				{"SET", "auth-before", "one"}, // slow command before AUTH
				{"AUTH", "s3cret"},
				{"GET", "auth-before"},
				{"SET", "auth-after", "two"}, // slow command after AUTH and before failed AUTH
				{"AUTH", "wrong"},            // failed AUTH revokes the authenticated state
				{"GET", "auth-after"},
				{"AUTH", "s3cret"},
				{"GET", "auth-after"},
				{"PING"},
			},
			want: []string{
				noauth,
				invalidPass,
				noauth,
				"+OK\r\n",
				"+OK\r\n",
				"+OK\r\n",
				"$3\r\none\r\n",
				"+OK\r\n",
				invalidPass,
				noauth,
				"+OK\r\n",
				"$3\r\ntwo\r\n",
				"+PONG\r\n",
			},
		},
		{
			name: "failed SELECT preserves DB",
			cfg:  Config{MultiDB: true, DB: 3},
			cmds: [][]string{
				{"SELECT", "1"},
				{"SET", "select-pre", "one"}, // slow command before SELECT
				{"SELECT", "2"},
				{"GET", "select-pre"},
				{"SET", "select-after", "two"}, // slow command after SELECT
				{"SELECT", "1"},
				{"GET", "select-pre"},
				{"GET", "select-after"},
				{"SELECT", "99"},
				{"GET", "select-pre"},
				{"SELECT", "not-a-number"},
				{"GET", "select-pre"},
				{"SELECT", "-1"},
				{"GET", "select-pre"},
				{"SELECT", "2"},
				{"GET", "select-after"},
			},
			want: []string{
				"+OK\r\n",
				"+OK\r\n",
				"+OK\r\n",
				"$-1\r\n",
				"+OK\r\n",
				"+OK\r\n",
				"$3\r\none\r\n",
				"$-1\r\n",
				invalidDBIndex,
				"$3\r\none\r\n",
				invalidDBIndex,
				"$3\r\none\r\n",
				invalidDBIndex,
				"$3\r\none\r\n",
				"+OK\r\n",
				"$3\r\ntwo\r\n",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertPipelineSequence(t, tc.cfg, deterministicPipelineStore, tc.cmds, tc.want)
		})
	}
}

// slowStore delays the String operations SET/GET use, outside any lock, so
// commands on different keys can overlap.
type slowStore struct {
	storage.Store
	delay time.Duration
}

func (s slowStore) EnsureTypeExpiring(ctx context.Context, pk, expected string, cntDelta, nowEpoch int64) (int64, bool, error) {
	time.Sleep(s.delay)
	return s.Store.EnsureTypeExpiring(ctx, pk, expected, cntDelta, nowEpoch)
}

func (s slowStore) SetString(ctx context.Context, pk string, val []byte) error {
	time.Sleep(s.delay)
	return s.Store.SetString(ctx, pk, val)
}

func TestPipelineWindowOverlapsDistinctKeys(t *testing.T) {
	const n = 50
	const delay = 20 * time.Millisecond
	cmds := make([][]string, n)
	for i := range cmds {
		cmds[i] = []string{"SET", "k" + strconv.Itoa(i), "v"}
	}

	measure := func(window, shards int) (total, first time.Duration) {
		addr := startPipelineServer(t, slowStore{Store: newSyncStore(), delay: delay}, window, shards)
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(60 * time.Second))
		var buf []byte
		for _, cmd := range cmds {
			buf = append(buf, encodeCmd(cmd)...)
		}
		start := time.Now()
		if _, err := c.Write(buf); err != nil {
			t.Fatal(err)
		}
		r := bufio.NewReader(c)
		for i := 0; i < n; i++ {
			v, err := readRESP(r)
			if err != nil || string(v) != "+OK\r\n" {
				t.Fatalf("reply %d = %q, %v", i, v, err)
			}
			if i == 0 {
				first = time.Since(start)
			}
		}
		return time.Since(start), first
	}

	serial, _ := measure(0, 0)
	windowed, first := measure(256, 16)
	t.Logf("50 SETs: serial %v, windowed %v (first reply after %v)", serial, windowed, first)
	if windowed*2 > serial {
		t.Fatalf("windowed %v is not under half of serial %v", windowed, serial)
	}
	if first*2 > windowed {
		t.Fatalf("first reply after %v, the pipeline took %v: head did not commit early", first, windowed)
	}
}

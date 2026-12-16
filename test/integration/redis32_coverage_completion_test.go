package integration

import (
	"bytes"
	"strconv"
	"testing"
)

func TestRedis32ConnectionAndServerCoverage(t *testing.T) {
	d := newDiffer(t)
	d.eq("HELLO is unknown in Redis 3.2", bs("HELLO"))
	d.eq("HELLO with arguments is unknown", bs("HELLO"), bs("3"))
	d.eq("AUTH without requirepass", bs("AUTH"), bs("secret"))
	d.eqRawFresh("QUIT", []byte("QUIT\r\n"))
	d.eq("SAVE", bs("SAVE"))
	d.eq("BGSAVE", bs("BGSAVE"))
	if got := d.p.do(bs("BGREWRITEAOF")); !bytes.Equal(got, bs("+Background append only file rewriting started\r\n")) {
		t.Errorf("proxy BGREWRITEAOF fallback = %q", got)
	}
	if got := d.o.do(bs("BGREWRITEAOF")); !bytes.Contains(got, bs("Background append only file rewriting")) {
		t.Errorf("Redis BGREWRITEAOF = %q", got)
	}
	d.eqIntClose("LASTSAVE", 2, bs("LASTSAVE"))
	d.eq("ROLE", bs("ROLE"))
	d.eq("PFSELFTEST", bs("PFSELFTEST"))
	d.eq("SLOWLOG RESET", bs("SLOWLOG"), bs("RESET"))
	d.eq("SLOWLOG GET empty", bs("SLOWLOG"), bs("GET"))

	key := d.k("dbsize")
	beforeP := d.p.do(bs("DBSIZE"))
	if !bytes.Equal(beforeP, bs(":0\r\n")) {
		t.Errorf("proxy DBSIZE fallback = %q, want 0", beforeP)
	}
	beforeOracle, ok := intReply(d.o.do(bs("DBSIZE")))
	if !ok {
		t.Fatal("Redis DBSIZE returned a non-integer reply")
	}
	d.eq("DBSIZE delta setup", bs("SET"), key, bs("v"))
	if after := d.p.do(bs("DBSIZE")); !bytes.Equal(after, beforeP) {
		t.Errorf("proxy DBSIZE fallback changed: %q -> %q", beforeP, after)
	}
	afterOracle, ok := intReply(d.o.do(bs("DBSIZE")))
	if !ok || afterOracle-beforeOracle != 1 {
		t.Fatalf("Redis DBSIZE delta: %d -> %d", beforeOracle, afterOracle)
	}

	tp, okp := respArrayElements(d.p.do(bs("TIME")))
	to, oko := respArrayElements(d.o.do(bs("TIME")))
	if !okp || !oko || len(tp) != 2 || len(to) != 2 {
		t.Fatalf("TIME shape: proxy=%v oracle=%v", tp, to)
	}
	ps, perr := strconv.ParseInt(tp[0], 10, 64)
	os, oerr := strconv.ParseInt(to[0], 10, 64)
	pus, puerr := strconv.ParseInt(tp[1], 10, 64)
	ous, ouerr := strconv.ParseInt(to[1], 10, 64)
	if perr != nil || oerr != nil || puerr != nil || ouerr != nil || ps-os > 1 || os-ps > 1 || pus < 0 || pus > 999999 || ous < 0 || ous > 999999 {
		t.Fatalf("TIME values: proxy=%v oracle=%v", tp, to)
	}

	for name, c := range map[string]*respConn{"proxy": d.p, "oracle": d.o} {
		info := c.do(bs("INFO"), bs("server"))
		if len(info) == 0 || info[0] != '$' || !bytes.Contains(info, bs("# Server")) || !bytes.Contains(info, bs("redis_version:")) {
			t.Errorf("%s INFO server = %q", name, info)
		}
		if name == "oracle" && !bytes.Contains(info, bs("redis_version:3.2.")) {
			t.Errorf("Redis oracle is not 3.2.x: %q", info)
		}
	}

	if got := d.p.do(bs("COMMAND")); !bytes.Equal(got, bs("*0\r\n")) {
		t.Errorf("proxy COMMAND fallback = %q, want empty array", got)
	}
	if got := d.o.do(bs("COMMAND")); len(got) == 0 || got[0] != '*' || bytes.Equal(got, bs("*0\r\n")) {
		t.Errorf("Redis COMMAND = %q, want non-empty command table", got)
	}
	if got := d.p.do(bs("COMMAND"), bs("COUNT")); !bytes.Equal(got, bs(":0\r\n")) {
		t.Errorf("proxy COMMAND COUNT fallback = %q", got)
	}
	gotCommandCount := d.o.do(bs("COMMAND"), bs("COUNT"))
	if n, ok := intReply(gotCommandCount); !ok || n <= 0 {
		t.Errorf("Redis COMMAND COUNT = %q", gotCommandCount)
	}
	if got := d.p.do(bs("CLIENT"), bs("LIST")); !bytes.Equal(got, bs("+OK\r\n")) {
		t.Errorf("proxy CLIENT LIST fallback = %q", got)
	}
	if got := d.o.do(bs("CLIENT"), bs("LIST")); len(got) == 0 || got[0] != '$' {
		t.Errorf("Redis CLIENT LIST = %q, want bulk string", got)
	}
}

func TestRedis32CountersAcrossDBAndTTL(t *testing.T) {
	d := newDiffer(t)
	key, hash := d.k("counter"), d.k("hash")
	for _, db := range []string{"1", "2"} {
		d.eq("SELECT "+db, bs("SELECT"), bs(db))
		d.eq("INCR DB"+db, bs("INCR"), key)
		d.eq("INCRBY DB"+db, bs("INCRBY"), key, bs("2"))
		d.eq("HINCRBY DB"+db, bs("HINCRBY"), hash, bs("field"), bs("3"))
		d.eq("HLEN DB"+db, bs("HLEN"), hash)
	}
	d.eq("SELECT DB1 again", bs("SELECT"), bs("1"))
	d.eq("GET DB1 counter", bs("GET"), key)
	d.eq("HGET DB1 counter", bs("HGET"), hash, bs("field"))
	d.eq("PEXPIRE hash", bs("PEXPIRE"), hash, bs("10000"))
	d.eq("HINCRBY with TTL", bs("HINCRBY"), hash, bs("field"), bs("1"))
	d.eqIntClose("HINCRBY preserves PTTL", 100, bs("PTTL"), hash)
	d.eq("SELECT DB2 again", bs("SELECT"), bs("2"))
	d.eq("GET DB2 counter", bs("GET"), key)
	d.eq("HGET DB2 counter", bs("HGET"), hash, bs("field"))
}

func TestRedis32FloatCounterStorageNormalization(t *testing.T) {
	d := newDiffer(t)
	key, tiny, hash := d.k("float-native"), d.k("float-tiny"), d.k("float-hash")

	d.eq("INCRBYFLOAT creates decimal", bs("INCRBYFLOAT"), key, bs("1.25"))
	d.eq("INCRBYFLOAT normalizes scale", bs("INCRBYFLOAT"), key, bs("2.75"))
	d.eq("GET normalized float", bs("GET"), key)
	d.eq("INCR integral float", bs("INCR"), key)
	d.eq("INCRBYFLOAT makes fraction", bs("INCRBYFLOAT"), key, bs("-0.5"))
	d.eq("INCR rejects fraction", bs("INCR"), key)
	d.eq("failed INCR preserves fraction", bs("GET"), key)

	d.eq("INCRBYFLOAT rounds tiny result", bs("INCRBYFLOAT"), tiny, bs("1e-20"))
	d.eq("GET rounded tiny result", bs("GET"), tiny)
	d.eq("INCR rounded tiny result", bs("INCR"), tiny)

	d.eq("HINCRBYFLOAT creates decimal", bs("HINCRBYFLOAT"), hash, bs("field"), bs("1.25"))
	d.eq("HINCRBYFLOAT normalizes scale", bs("HINCRBYFLOAT"), hash, bs("field"), bs("2.75"))
	d.eq("HGET normalized float", bs("HGET"), hash, bs("field"))
	d.eq("HLEN native float", bs("HLEN"), hash)
	d.eq("HINCRBY integral float", bs("HINCRBY"), hash, bs("field"), bs("1"))
	d.eq("HINCRBYFLOAT makes fraction", bs("HINCRBYFLOAT"), hash, bs("field"), bs("-0.5"))
	d.eq("HINCRBY rejects fraction", bs("HINCRBY"), hash, bs("field"), bs("1"))
	d.eq("failed HINCRBY preserves fraction", bs("HGET"), hash, bs("field"))
	d.eq("HLEN after float errors", bs("HLEN"), hash)
}

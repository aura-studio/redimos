package command

import (
	"bytes"
	"sort"
	"strings"
	"testing"
)

func shardTestTable(t *testing.T) Table {
	t.Helper()
	r := NewRouterWithStorage(Config{MultiDB: true}, Storage{Store: newFakeStringStore(), Now: fixedNow(1000)})
	return r.Table
}

func bargs(parts ...string) [][]byte {
	out := make([][]byte, len(parts))
	for i, p := range parts {
		out[i] = []byte(p)
	}
	return out
}

type shardDisposition uint8

const (
	shardBarrier shardDisposition = iota
	shardAlways
	shardSingleKey
)

type shardMatrixEntry struct {
	args         [][]byte
	multiKeyArgs [][]byte
	disposition  shardDisposition
}

func alwaysShardable(args ...string) shardMatrixEntry {
	return shardMatrixEntry{args: bargs(args...), disposition: shardAlways}
}

func singleKeyShardableForTest(single, multi []string) shardMatrixEntry {
	return shardMatrixEntry{
		args:         bargs(single...),
		multiKeyArgs: bargs(multi...),
		disposition:  shardSingleKey,
	}
}

func barrierCommand(args ...string) shardMatrixEntry {
	return shardMatrixEntry{args: bargs(args...), disposition: shardBarrier}
}

// shardTestMatrix is an independent, hand-written specification of the routing
// contract. In particular, it is not built from shardableCommands or
// singleKeyShardable: changing either production list cannot change an expected
// result here. Every registered command has a Table-arity-valid invocation so a
// barrier expectation cannot accidentally be satisfied by an arity error.
func shardTestMatrix() map[string]shardMatrixEntry {
	return map[string]shardMatrixEntry{
		// Strings.
		"get":         alwaysShardable("GET", "key"),
		"set":         alwaysShardable("SET", "key", "value"),
		"setnx":       alwaysShardable("SETNX", "key", "value"),
		"setex":       alwaysShardable("SETEX", "key", "10", "value"),
		"psetex":      alwaysShardable("PSETEX", "key", "1000", "value"),
		"getset":      alwaysShardable("GETSET", "key", "value"),
		"mget":        barrierCommand("MGET", "key", "other"),
		"mset":        barrierCommand("MSET", "key", "value", "other", "value2"),
		"msetnx":      barrierCommand("MSETNX", "key", "value", "other", "value2"),
		"incr":        alwaysShardable("INCR", "key"),
		"decr":        alwaysShardable("DECR", "key"),
		"incrby":      alwaysShardable("INCRBY", "key", "1"),
		"decrby":      alwaysShardable("DECRBY", "key", "1"),
		"incrbyfloat": alwaysShardable("INCRBYFLOAT", "key", "1.5"),
		"append":      alwaysShardable("APPEND", "key", "value"),
		"strlen":      alwaysShardable("STRLEN", "key"),
		"setrange":    alwaysShardable("SETRANGE", "key", "0", "value"),
		"getrange":    alwaysShardable("GETRANGE", "key", "0", "-1"),
		"substr":      alwaysShardable("SUBSTR", "key", "0", "-1"),

		// Bits.
		"setbit":   alwaysShardable("SETBIT", "key", "0", "1"),
		"getbit":   alwaysShardable("GETBIT", "key", "0"),
		"bitcount": alwaysShardable("BITCOUNT", "key"),
		"bitpos":   alwaysShardable("BITPOS", "key", "1"),
		"bitop":    barrierCommand("BITOP", "AND", "destination", "key", "other"),
		"bitfield": alwaysShardable("BITFIELD", "key", "GET", "u8", "0"),

		// Hashes.
		"hset":         alwaysShardable("HSET", "key", "field", "value"),
		"hsetnx":       alwaysShardable("HSETNX", "key", "field", "value"),
		"hget":         alwaysShardable("HGET", "key", "field"),
		"hmset":        alwaysShardable("HMSET", "key", "field", "value"),
		"hmget":        alwaysShardable("HMGET", "key", "field"),
		"hgetall":      alwaysShardable("HGETALL", "key"),
		"hdel":         alwaysShardable("HDEL", "key", "field"),
		"hexists":      alwaysShardable("HEXISTS", "key", "field"),
		"hkeys":        alwaysShardable("HKEYS", "key"),
		"hvals":        alwaysShardable("HVALS", "key"),
		"hlen":         alwaysShardable("HLEN", "key"),
		"hincrby":      alwaysShardable("HINCRBY", "key", "field", "1"),
		"hincrbyfloat": alwaysShardable("HINCRBYFLOAT", "key", "field", "1.5"),
		"hstrlen":      alwaysShardable("HSTRLEN", "key", "field"),
		"hscan":        barrierCommand("HSCAN", "key", "0"),

		// Keys and keyspace operations.
		"del": singleKeyShardableForTest(
			[]string{"DEL", "key"},
			[]string{"DEL", "key", "other"},
		),
		"exists": singleKeyShardableForTest(
			[]string{"EXISTS", "key"},
			[]string{"EXISTS", "key", "other"},
		),
		"touch": singleKeyShardableForTest(
			[]string{"TOUCH", "key"},
			[]string{"TOUCH", "key", "other"},
		),
		"type":      alwaysShardable("TYPE", "key"),
		"expire":    alwaysShardable("EXPIRE", "key", "10"),
		"expireat":  alwaysShardable("EXPIREAT", "key", "100000"),
		"pexpire":   alwaysShardable("PEXPIRE", "key", "1000"),
		"pexpireat": alwaysShardable("PEXPIREAT", "key", "1000000"),
		"ttl":       alwaysShardable("TTL", "key"),
		"pttl":      alwaysShardable("PTTL", "key"),
		"persist":   alwaysShardable("PERSIST", "key"),
		"scan":      barrierCommand("SCAN", "0"),
		"keys":      barrierCommand("KEYS", "pattern"),
		"rename":    barrierCommand("RENAME", "source", "destination"),
		"renamenx":  barrierCommand("RENAMENX", "source", "destination"),
		"flushall":  barrierCommand("FLUSHALL"),
		"flushdb":   barrierCommand("FLUSHDB"),

		// Lists.
		"lpush":     alwaysShardable("LPUSH", "key", "value"),
		"rpush":     alwaysShardable("RPUSH", "key", "value"),
		"lpushx":    alwaysShardable("LPUSHX", "key", "value"),
		"rpushx":    alwaysShardable("RPUSHX", "key", "value"),
		"lpop":      alwaysShardable("LPOP", "key"),
		"rpop":      alwaysShardable("RPOP", "key"),
		"lrange":    alwaysShardable("LRANGE", "key", "0", "-1"),
		"lindex":    alwaysShardable("LINDEX", "key", "0"),
		"llen":      alwaysShardable("LLEN", "key"),
		"lset":      alwaysShardable("LSET", "key", "0", "value"),
		"ltrim":     alwaysShardable("LTRIM", "key", "0", "-1"),
		"lrem":      alwaysShardable("LREM", "key", "0", "value"),
		"linsert":   alwaysShardable("LINSERT", "key", "BEFORE", "pivot", "value"),
		"rpoplpush": barrierCommand("RPOPLPUSH", "source", "destination"),

		// Sets.
		"sadd":        alwaysShardable("SADD", "key", "member"),
		"srem":        alwaysShardable("SREM", "key", "member"),
		"sismember":   alwaysShardable("SISMEMBER", "key", "member"),
		"smembers":    alwaysShardable("SMEMBERS", "key"),
		"scard":       alwaysShardable("SCARD", "key"),
		"spop":        alwaysShardable("SPOP", "key"),
		"srandmember": alwaysShardable("SRANDMEMBER", "key"),
		"sscan":       barrierCommand("SSCAN", "key", "0"),
		"sunion":      barrierCommand("SUNION", "key", "other"),
		"sinter":      barrierCommand("SINTER", "key", "other"),
		"sdiff":       barrierCommand("SDIFF", "key", "other"),
		"sunionstore": barrierCommand("SUNIONSTORE", "destination", "key", "other"),
		"sinterstore": barrierCommand("SINTERSTORE", "destination", "key", "other"),
		"sdiffstore":  barrierCommand("SDIFFSTORE", "destination", "key", "other"),
		"smove":       barrierCommand("SMOVE", "source", "destination", "member"),

		// Sorted sets.
		"zadd":             alwaysShardable("ZADD", "key", "1", "member"),
		"zrem":             alwaysShardable("ZREM", "key", "member"),
		"zscore":           alwaysShardable("ZSCORE", "key", "member"),
		"zincrby":          alwaysShardable("ZINCRBY", "key", "1", "member"),
		"zcard":            alwaysShardable("ZCARD", "key"),
		"zcount":           alwaysShardable("ZCOUNT", "key", "-inf", "+inf"),
		"zrange":           alwaysShardable("ZRANGE", "key", "0", "-1"),
		"zrevrange":        alwaysShardable("ZREVRANGE", "key", "0", "-1"),
		"zrangebyscore":    alwaysShardable("ZRANGEBYSCORE", "key", "-inf", "+inf"),
		"zrevrangebyscore": alwaysShardable("ZREVRANGEBYSCORE", "key", "+inf", "-inf"),
		"zrank":            alwaysShardable("ZRANK", "key", "member"),
		"zrevrank":         alwaysShardable("ZREVRANK", "key", "member"),
		"zremrangebyrank":  alwaysShardable("ZREMRANGEBYRANK", "key", "0", "-1"),
		"zremrangebyscore": alwaysShardable("ZREMRANGEBYSCORE", "key", "-inf", "+inf"),
		"zscan":            barrierCommand("ZSCAN", "key", "0"),
		"zrangebylex":      alwaysShardable("ZRANGEBYLEX", "key", "-", "+"),
		"zrevrangebylex":   alwaysShardable("ZREVRANGEBYLEX", "key", "+", "-"),
		"zlexcount":        alwaysShardable("ZLEXCOUNT", "key", "-", "+"),
		"zremrangebylex":   alwaysShardable("ZREMRANGEBYLEX", "key", "-", "+"),
		"zunionstore":      barrierCommand("ZUNIONSTORE", "destination", "1", "key"),
		"zinterstore":      barrierCommand("ZINTERSTORE", "destination", "1", "key"),

		// HyperLogLog.
		"pfadd": alwaysShardable("PFADD", "key", "member"),
		"pfcount": singleKeyShardableForTest(
			[]string{"PFCOUNT", "key"},
			[]string{"PFCOUNT", "key", "other"},
		),
		"pfmerge": barrierCommand("PFMERGE", "destination", "key", "other"),
		"pfdebug": barrierCommand("PFDEBUG", "GETREG", "key"),

		// Geo, including the read-only radius variants.
		"geoadd":               alwaysShardable("GEOADD", "key", "0", "0", "member"),
		"geodist":              alwaysShardable("GEODIST", "key", "member1", "member2"),
		"geopos":               alwaysShardable("GEOPOS", "key", "member"),
		"geohash":              alwaysShardable("GEOHASH", "key", "member"),
		"georadius":            barrierCommand("GEORADIUS", "key", "0", "0", "1", "km"),
		"georadiusbymember":    barrierCommand("GEORADIUSBYMEMBER", "key", "member", "1", "km"),
		"georadius_ro":         barrierCommand("GEORADIUS_RO", "key", "0", "0", "1", "km"),
		"georadiusbymember_ro": barrierCommand("GEORADIUSBYMEMBER_RO", "key", "member", "1", "km"),

		// Connection commands.
		"hello":  barrierCommand("HELLO"),
		"ping":   barrierCommand("PING"),
		"echo":   barrierCommand("ECHO", "message"),
		"auth":   barrierCommand("AUTH", "password"),
		"select": barrierCommand("SELECT", "0"),
		"quit":   barrierCommand("QUIT"),

		// Client-probe, observability, persistence, and replication stubs.
		"command":      barrierCommand("COMMAND", "COUNT"),
		"client":       barrierCommand("CLIENT", "GETNAME"),
		"config":       barrierCommand("CONFIG", "GET", "maxmemory"),
		"dbsize":       barrierCommand("DBSIZE"),
		"time":         barrierCommand("TIME"),
		"info":         barrierCommand("INFO", "server"),
		"slowlog":      barrierCommand("SLOWLOG", "GET"),
		"save":         barrierCommand("SAVE"),
		"bgsave":       barrierCommand("BGSAVE", "SCHEDULE"),
		"bgrewriteaof": barrierCommand("BGREWRITEAOF"),
		"lastsave":     barrierCommand("LASTSAVE"),
		"role":         barrierCommand("ROLE"),
		"wait":         barrierCommand("WAIT", "0", "0"),
		"pfselftest":   barrierCommand("PFSELFTEST"),

		// Explicitly rejected Pub/Sub, scripting, transaction, and blocking commands.
		"subscribe":    barrierCommand("SUBSCRIBE", "channel"),
		"unsubscribe":  barrierCommand("UNSUBSCRIBE", "channel"),
		"psubscribe":   barrierCommand("PSUBSCRIBE", "pattern"),
		"punsubscribe": barrierCommand("PUNSUBSCRIBE", "pattern"),
		"publish":      barrierCommand("PUBLISH", "channel", "message"),
		"pubsub":       barrierCommand("PUBSUB", "CHANNELS"),
		"eval":         barrierCommand("EVAL", "return 1", "0"),
		"evalsha":      barrierCommand("EVALSHA", "deadbeef", "0"),
		"script":       barrierCommand("SCRIPT", "EXISTS", "deadbeef"),
		"multi":        barrierCommand("MULTI"),
		"exec":         barrierCommand("EXEC"),
		"discard":      barrierCommand("DISCARD"),
		"watch":        barrierCommand("WATCH", "key"),
		"unwatch":      barrierCommand("UNWATCH"),
		"blpop":        barrierCommand("BLPOP", "key", "0"),
		"brpop":        barrierCommand("BRPOP", "key", "0"),
		"brpoplpush":   barrierCommand("BRPOPLPUSH", "source", "destination", "0"),

		// Other explicitly rejected commands.
		"shutdown":       barrierCommand("SHUTDOWN", "NOSAVE"),
		"asking":         barrierCommand("ASKING"),
		"readonly":       barrierCommand("READONLY"),
		"readwrite":      barrierCommand("READWRITE"),
		"replconf":       barrierCommand("REPLCONF", "ACK", "0"),
		"randomkey":      barrierCommand("RANDOMKEY"),
		"move":           barrierCommand("MOVE", "key", "1"),
		"sort":           barrierCommand("SORT", "key"),
		"object":         barrierCommand("OBJECT", "ENCODING", "key"),
		"monitor":        barrierCommand("MONITOR"),
		"cluster":        barrierCommand("CLUSTER", "INFO"),
		"latency":        barrierCommand("LATENCY", "LATEST"),
		"debug":          barrierCommand("DEBUG", "SLEEP", "0"),
		"dump":           barrierCommand("DUMP", "key"),
		"restore":        barrierCommand("RESTORE", "key", "0", "payload"),
		"restore-asking": barrierCommand("RESTORE-ASKING", "key", "0", "payload"),
		"migrate":        barrierCommand("MIGRATE", "host", "6379", "key", "0", "1000"),
		"sync":           barrierCommand("SYNC"),
		"psync":          barrierCommand("PSYNC", "?", "-1"),
		"slaveof":        barrierCommand("SLAVEOF", "host", "6379"),
	}
}

func sortedShardMatrixNames(matrix map[string]shardMatrixEntry) []string {
	names := make([]string, 0, len(matrix))
	for name := range matrix {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func TestShardMatrixCoverage(t *testing.T) {
	table := shardTestTable(t)
	matrix := shardTestMatrix()

	for name, spec := range table {
		entry, ok := matrix[name]
		if !ok {
			t.Errorf("registered command %q is missing from the independent shard matrix", name)
			continue
		}
		if len(entry.args) == 0 || !strings.EqualFold(string(entry.args[0]), name) {
			t.Errorf("command %q has mismatched matrix arguments %q", name, entry.args)
		}
		if !spec.arityOK(len(entry.args)) {
			t.Errorf("command %q matrix arguments %q have arity %d, which does not satisfy Table arity %d", name, entry.args, len(entry.args), spec.Arity)
		}
		if entry.disposition != shardBarrier && len(entry.args) < 2 {
			t.Errorf("command %q is marked shardable without a key argument", name)
		}
		if entry.disposition == shardSingleKey {
			if len(entry.multiKeyArgs) <= 2 || !strings.EqualFold(string(entry.multiKeyArgs[0]), name) {
				t.Errorf("command %q has invalid multi-key matrix arguments %q", name, entry.multiKeyArgs)
			}
			if !spec.arityOK(len(entry.multiKeyArgs)) {
				t.Errorf("command %q multi-key arguments %q do not satisfy Table arity %d", name, entry.multiKeyArgs, spec.Arity)
			}
		}
	}
	for name := range matrix {
		if _, ok := table[name]; !ok {
			t.Errorf("shard matrix contains unregistered command %q", name)
		}
	}

	// Use the production lists only to check matrix coverage and category drift;
	// expected classifier results still come exclusively from shardTestMatrix.
	for _, name := range shardableCommands {
		entry, ok := matrix[name]
		if !ok {
			t.Errorf("shardable command %q is missing from the independent shard matrix", name)
		} else if entry.disposition != shardAlways {
			t.Errorf("shardable command %q has matrix disposition %v, want always-shardable", name, entry.disposition)
		}
		if _, ok := table[name]; !ok {
			t.Errorf("shardable command %q is not registered", name)
		}
	}
	for _, name := range singleKeyShardable {
		entry, ok := matrix[name]
		if !ok {
			t.Errorf("single-key shardable command %q is missing from the independent shard matrix", name)
		} else if entry.disposition != shardSingleKey {
			t.Errorf("single-key shardable command %q has matrix disposition %v, want single-key-shardable", name, entry.disposition)
		}
		if _, ok := table[name]; !ok {
			t.Errorf("single-key shardable command %q is not registered", name)
		}
	}
}

func shardTestWithCommand(args [][]byte, name string) [][]byte {
	out := append([][]byte(nil), args...)
	out[0] = []byte(name)
	return out
}

func shardTestMixedCase(name string) string {
	out := []byte(strings.ToLower(name))
	upper := false
	for i, c := range out {
		if c < 'a' || c > 'z' {
			continue
		}
		if upper {
			out[i] = c - ('a' - 'A')
		}
		upper = !upper
	}
	return string(out)
}

func assertShardClassification(t *testing.T, classify func([][]byte) ([]byte, bool), args [][]byte, wantShardable bool) {
	t.Helper()
	key, shardable := classify(args)
	commandName := "<empty>"
	if len(args) > 0 {
		commandName = string(args[0])
	}
	if !wantShardable {
		if shardable || key != nil {
			t.Errorf("command %q args %q: got (%q, %v), want barrier (nil, false)", commandName, args, key, shardable)
		}
		return
	}
	if !shardable || !bytes.Equal(key, args[1]) {
		t.Errorf("command %q args %q: got (%q, %v), want (%q, true)", commandName, args, key, shardable, args[1])
	}
}

func TestShardKeyFuncTableMatrix(t *testing.T) {
	classify := ShardKeyFunc(shardTestTable(t))
	matrix := shardTestMatrix()

	for _, name := range sortedShardMatrixNames(matrix) {
		entry := matrix[name]
		t.Run(name, func(t *testing.T) {
			variants := []struct {
				name string
				args [][]byte
			}{
				{name: "upper", args: entry.args},
				{name: "lower", args: shardTestWithCommand(entry.args, strings.ToLower(name))},
				{name: "mixed", args: shardTestWithCommand(entry.args, shardTestMixedCase(name))},
			}
			for _, variant := range variants {
				t.Run(variant.name, func(t *testing.T) {
					assertShardClassification(t, classify, variant.args, entry.disposition != shardBarrier)
				})
			}
			if entry.disposition == shardSingleKey {
				t.Run("multi_key_is_barrier", func(t *testing.T) {
					assertShardClassification(t, classify, entry.multiKeyArgs, false)
				})
			}
		})
	}
}

func TestShardKeyFuncInvalidArity(t *testing.T) {
	table := shardTestTable(t)
	classify := ShardKeyFunc(table)
	matrix := shardTestMatrix()

	for _, name := range sortedShardMatrixNames(matrix) {
		entry := matrix[name]
		if entry.disposition == shardBarrier {
			continue
		}
		spec := table[name]
		t.Run(name, func(t *testing.T) {
			invalid := []struct {
				name string
				args [][]byte
			}{
				{name: "command_only", args: bargs(string(entry.args[0]))},
			}
			if spec.Arity > 0 {
				if spec.Arity > 2 {
					invalid = append(invalid, struct {
						name string
						args [][]byte
					}{name: "too_few", args: entry.args[:spec.Arity-1]})
				}
				tooMany := append([][]byte(nil), entry.args...)
				tooMany = append(tooMany, []byte("extra"))
				invalid = append(invalid, struct {
					name string
					args [][]byte
				}{name: "too_many", args: tooMany})
			} else if minimum := -spec.Arity; minimum > 2 {
				invalid = append(invalid, struct {
					name string
					args [][]byte
				}{name: "too_few", args: entry.args[:minimum-1]})
			}
			for _, test := range invalid {
				t.Run(test.name, func(t *testing.T) {
					assertShardClassification(t, classify, test.args, false)
				})
			}
		})
	}
}

func TestShardKeyFuncEmptyAndUnknown(t *testing.T) {
	classify := ShardKeyFunc(shardTestTable(t))
	tests := []struct {
		name string
		args [][]byte
	}{
		{name: "nil", args: nil},
		{name: "empty", args: [][]byte{}},
		{name: "empty_command_name", args: bargs("", "key")},
		{name: "unknown", args: bargs("NOSUCHCOMMAND", "key")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertShardClassification(t, classify, test.args, false)
		})
	}
}

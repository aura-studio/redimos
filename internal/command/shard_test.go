package command

import "testing"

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

// Every listed command must be registered, otherwise a typo or a rename would
// silently turn it into a barrier and the list would rot unnoticed.
func TestShardableCommandsAreRegistered(t *testing.T) {
	table := shardTestTable(t)
	for _, n := range append(append([]string{}, shardableCommands...), singleKeyShardable...) {
		if _, ok := table[n]; !ok {
			t.Errorf("shardable command %q is not registered", n)
		}
	}
}

func TestShardKeyFunc(t *testing.T) {
	f := ShardKeyFunc(shardTestTable(t))

	shardable := [][][]byte{
		bargs("GET", "k"),
		bargs("set", "k", "v"),
		bargs("SET", "k", "v", "EX", "10"),
		bargs("HSET", "k", "f", "v"),
		bargs("ZADD", "k", "1", "m"),
		bargs("EXPIRE", "k", "10"),
		bargs("DEL", "k"),
		bargs("EXISTS", "k"),
		bargs("TOUCH", "k"),
		bargs("PFCOUNT", "k"),
	}
	for _, a := range shardable {
		key, ok := f(a)
		if !ok || string(key) != "k" {
			t.Errorf("%q: got (%q, %v), want (\"k\", true)", a, key, ok)
		}
	}

	barriers := [][][]byte{
		bargs("PING"),
		bargs("GET"),               // no key
		bargs("GET", "k", "extra"), // wrong arity: router writes the error in order
		bargs("MGET", "a", "b"),
		bargs("MSET", "a", "1", "b", "2"),
		bargs("RENAME", "a", "b"),
		bargs("SELECT", "1"),
		bargs("AUTH", "pw"),
		bargs("QUIT"),
		bargs("SCAN", "0"),
		bargs("HSCAN", "k", "0"),
		bargs("GEORADIUS", "k", "0", "0", "1", "km"),
		bargs("FLUSHDB"),
		bargs("DEL", "a", "b"),
		bargs("EXISTS", "a", "b"),
		bargs("PFCOUNT", "a", "b"),
		bargs("SUNIONSTORE", "d", "a", "b"),
		bargs("MULTI"),
		bargs("NOSUCHCOMMAND", "k"),
	}
	for _, a := range barriers {
		if key, ok := f(a); ok {
			t.Errorf("%q: got (%q, true), want barrier", a, key)
		}
	}
}

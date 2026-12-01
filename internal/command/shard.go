package command

// shardableCommands lists the commands that may run concurrently with commands on
// OTHER keys from the same pipeline window. Each one names exactly one key, at
// args[1], reads and writes only that key's items, and neither reads nor writes
// connection state, so running it out of order relative to commands on other keys
// is invisible to its own connection. Commands on the same key still run in their
// original order because they hash to the same shard.
//
// Every command NOT listed here runs as a window barrier: multi-key commands
// (MGET, MSET, RENAME, SMOVE, RPOPLPUSH, the *STORE and set-algebra commands,
// BITOP, PFMERGE), GEORADIUS* (their STORE options write another key), the SCAN
// family (shared cursor registry), connection and server commands (AUTH, SELECT,
// QUIT, PING, INFO, FLUSHDB, ...), and every rejected or stubbed command. A newly
// added command is therefore a barrier until it is reviewed and listed here.
var shardableCommands = []string{
	// strings
	"get", "set", "setnx", "setex", "psetex", "getset", "incr", "decr", "incrby",
	"decrby", "incrbyfloat", "append", "strlen", "setrange", "getrange", "substr",
	// bits
	"getbit", "setbit", "bitcount", "bitpos", "bitfield",
	// hashes
	"hget", "hset", "hsetnx", "hmset", "hmget", "hdel", "hgetall", "hkeys", "hvals",
	"hlen", "hexists", "hincrby", "hincrbyfloat", "hstrlen",
	// lists
	"lpush", "rpush", "lpushx", "rpushx", "lpop", "rpop", "llen", "lrange", "lindex",
	"lset", "lrem", "ltrim", "linsert",
	// sets
	"sadd", "srem", "smembers", "sismember", "scard", "spop", "srandmember",
	// sorted sets
	"zadd", "zrem", "zscore", "zincrby", "zcard", "zcount", "zrank", "zrevrank",
	"zrange", "zrevrange", "zrangebyscore", "zrevrangebyscore", "zlexcount",
	"zrangebylex", "zrevrangebylex", "zremrangebyrank", "zremrangebyscore",
	"zremrangebylex",
	// geo (single key; GEORADIUS* excluded for their STORE options)
	"geoadd", "geopos", "geodist", "geohash",
	// hyperloglog
	"pfadd",
	// keys
	"expire", "pexpire", "expireat", "pexpireat", "ttl", "pttl", "persist", "type",
}

// singleKeyShardable lists commands that are shardable only in their one-key form
// (exactly two arguments); with several keys they are barriers.
var singleKeyShardable = []string{"del", "exists", "touch", "pfcount"}

// ShardKeyFunc returns the server.Options.ShardKey classifier for t. It reports
// (args[1], true) for a shardable command and (nil, false) for anything else, which
// the server then runs as a barrier. A command is a barrier when it has no key
// argument, is not listed above, is not registered in t, or has the wrong number of
// arguments (so the router writes the arity error in its serial position). Names
// absent from t are ignored, so the classifier never covers an unregistered or
// renamed command.
func ShardKeyFunc(t Table) func(args [][]byte) ([]byte, bool) {
	always := make(map[string]bool, len(shardableCommands))
	one := make(map[string]bool, len(singleKeyShardable))
	for _, n := range shardableCommands {
		if _, ok := t[n]; ok {
			always[n] = true
		}
	}
	for _, n := range singleKeyShardable {
		if _, ok := t[n]; ok {
			one[n] = true
		}
	}

	return func(args [][]byte) ([]byte, bool) {
		if len(args) < 2 {
			return nil, false
		}
		name := toLower(string(args[0]))
		switch {
		case always[name]:
		case one[name] && len(args) == 2:
		default:
			return nil, false
		}
		if !t[name].arityOK(len(args)) {
			return nil, false
		}
		return args[1], true
	}
}

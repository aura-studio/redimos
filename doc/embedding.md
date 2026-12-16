# In-process embedding (`redimos.NewInProcessClient`)

redimos can be embedded **in-process** and driven with the standard
[go-redis](https://github.com/redis/go-redis) client over an **in-memory
connection** — no TCP, no kernel networking. This is an additive API alongside the
`cmd/redimos` TCP proxy binary; the TCP path is unchanged.

```go
client, closer, err := redimos.NewInProcessClient(ddb, redimos.Options{
    Table:   "redis-data",
    MultiDB: true,
})
if err != nil {
    return err
}
defer closer.Close()

client.Set(ctx, "k", "v", 0) // standard *redis.Client, but in-process
```

## What it is

`NewInProcessClient` returns a `*redis.Client` (the ordinary go-redis client) wired
to an in-process redimos proxy through a **buffered in-memory `net.Conn`**. Every
go-redis command the proxy implements works exactly as it does over TCP — same RESP2
wire behaviour, same command semantics, same per-connection serial pipelining — but
nothing touches the network.

It differs from the TCP proxy in exactly two ways, both intentional:

- **Synchronous delete.** A `DEL` (and any expiry-driven reclamation) removes the
  key's meta and then reclaims its member items **inline, before the command
  returns**, under the same `IsLive` recreate-guard the async path uses (a
  DEL-then-recreate race never wipes the new incarnation). There is no lazy-delete
  queue and no window in which members linger.
- **Zero background goroutines.** The embedding starts **none** of the TCP binary's
  background workers: no async lazy-delete worker, no orphan sweeper, no backend
  health probe, and no metrics HTTP server. The only goroutines are the
  per-connection redcon serving goroutines (one per go-redis pooled connection), and
  `closer.Close()` ends those too.

Everything else — command dispatch, the storage seam over redimo/DynamoDB, the meta
type/expiry/counter logic, SCAN cursor handling — is the **same code** the TCP binary
runs; the embedding just re-wires it without the network transport and background
workers.

## When to use which

| Use | When |
| --- | --- |
| **`NewInProcessClient`** (this API) | Your Go program wants Redis-3.2 semantics on DynamoDB, in-process, driven with the familiar go-redis API, with synchronous deletes and no background goroutines. Best for embedding in a service or a test without standing up a separate proxy process. |
| **`cmd/redimos` TCP proxy** | Multiple / non-Go clients, or you want the operational surface: `/metrics`, `/healthz`, `/readyz`, the async lazy-delete queue, the orphan sweeper, circuit breaker, request logging. Run it as a sidecar/standalone and connect any Redis client over TCP. |
| **redimo library directly** | You want the DynamoDB-native API (not RESP/Redis semantics) and are willing to give up the Redis command surface, meta layer and proxy behaviour. |

## API

```go
func NewInProcessClient(ddb *dynamodb.Client, opts Options) (*redis.Client, io.Closer, error)
```

- `ddb` — a configured AWS SDK v2 `*dynamodb.Client` (the same client you would pass
  to the TCP binary via its endpoint/credential flags).
- Returns the go-redis `*redis.Client`, an `io.Closer` that tears the proxy down
  (closes every in-memory connection, ending its serving goroutine), and any
  construction error.
- Call `closer.Close()` when done. Closing the returned `*redis.Client` too is fine
  (and conventional), but closing the `io.Closer` already severs the server side.

### `Options`

The embedding-relevant subset of the `cmd/redimos` flags — the knobs that shape the
Store and the command Router. Background-worker and observability flags do not apply
(the embedding starts none of those). The zero value builds a single-DB,
strongly-consistent proxy over the redimo default table.

| Field | Meaning | Default |
| --- | --- | --- |
| `Table` | DynamoDB single-table name. | redimo default table |
| `Consistency` | `"strong"` (reads its own writes, like Redis) or `"eventual"`. | `"strong"` |
| `CounterMode` | `"cas"` or `"native"` String/Hash counters; empty selects `"cas"`. Any other non-empty value is rejected during construction. | `""` (`"cas"`) |
| `MultiDB` | Permit `SELECT` of a non-zero DB index (keys map to a `d{n}:` prefix). | `false` |
| `Databases` | Logical DB count `SELECT` accepts when `MultiDB` is set: valid index `[0, Databases)`. | `16` |
| `MaxCollectionResult` | Cap members a whole-collection reply (HGETALL/SMEMBERS/LRANGE/…) may materialize; `0` disables. | `0` |
| `MaxCommandBytes` | Reject a single command whose raw wire size exceeds N bytes; `0` disables. | `0` |
| `AutoCreateTable` | Create the table with redimo's schema if missing, else verify an existing table is redimo-compatible, before returning (mirrors the CLI `-auto-create-table`; needs `dynamodb:DescribeTable`+`CreateTable`). | `false` |
| `PipelineWindow` | Max commands of one pipelining connection in flight at once (mirrors `-pipeline-window`); range `[0, 65536]`, `0` keeps strictly serial execution. | `0` |
| `PipelineShards` | Per-connection workers that commands on different keys are hashed onto (mirrors `-pipeline-shards`); range `[0, 1024]`, `0` keeps strictly serial execution. | `0` |

### Counter modes

`CounterMode` is scoped to this Store. Empty and `"cas"` preserve the existing
Binary CAS behavior; any non-empty value other than `"cas"` or `"native"` is
rejected before serving resources are created. `"native"` uses conditional
DynamoDB ADD for INCR, DECR, INCRBY, DECRBY, and HINCRBY when the value is absent
or an unmarked Number and the result stays in int64. It also uses ADD for finite,
nonzero INCRBYFLOAT/HINCRBYFLOAT deltas on absent or Number values. Neither path
uses old-value equality CAS. `UPDATED_OLD` supplies Hash field existence so HLEN
and `meta.cnt` increase only when a command creates a field.

Binary integers use the strict CAS fallback and are written back as Number on
success in native mode. That conditional write also removes any old `nf`, so a
later integer can re-enter native ADD. A successful finite Binary float CAS
becomes a Number with a fresh 16-byte random `nf` generation marker. Integer ADD
excludes marked values, so an integer command cannot modify a fractional value
before strict parsing rejects it. Zero/nonfinite deltas, Binary type mismatches,
and DynamoDB Number range or precision errors retain CAS behavior. Both modes
read Binary (`B`) and Number (`N`), while ordinary
SET/HSET/GETSET/APPEND/SETRANGE writes remain Binary.

Float replies and reads use Redis-style decimal normalization (`4.00` becomes
`4`; `1e-20` becomes `0`). If normalization changes the numeric value, native
mode issues a second, best-effort conditional SET after ADD. It must match both
the exact sum and the ADD's generation marker, so a later update cannot be
overwritten even if another writer changes the number and then changes it back.
Native decimal accumulation can diverge in its last digits from CAS float64
accumulation and Redis long double accumulation.
DynamoDB's 38-digit Number range/precision and non-finite-value limits remain
compatibility boundaries; native does not eliminate all conditional writes or
guarantee equivalence for arbitrary external Numbers.

Deploy the N-aware build in CAS mode before enabling native. After native mode
has produced Number values, roll back only to an N-aware CAS build, never to a
Binary-only version.

### Pipeline window mode

By default every connection runs its commands strictly one at a time, so a go-redis
`Pipelined` batch of N commands costs N DynamoDB round trips back to back, and go-redis
applies one `ReadTimeout` (3s by default) to the whole batch. Setting both
`PipelineWindow` and `PipelineShards` above 0 (for example 256 and 16, the CLI defaults)
lets a pipelined batch run commands on different keys concurrently:

- Single-key commands (GET, SET, HSET, INCR, ZADD, EXPIRE, …) are hashed by key onto
  `PipelineShards` workers. Commands on the same key run in the order sent.
- Every other command (multi-key commands, SELECT, AUTH, QUIT, the SCAN family, and any
  command not on the list) is a barrier: it starts after everything before it finished,
  and nothing after it starts until it is done.
- Replies come back in the order sent, byte-for-byte as with serial execution.

Writes to different keys may become visible to **other** connections in a different
order than they were sent. Code that relies on "write the data, then write the ready
flag" across two keys within one pipeline should split them into two pipelines or use a
single multi-key command such as `MSET`. The embedding uses the `*dynamodb.Client` you
pass in unchanged; if you enable many shards, consider raising its HTTP transport's
`MaxIdleConnsPerHost` (the AWS SDK default is 10). See `doc/flags.md` §4a for sizing.

## Example

Complete, copy-pasteable examples live in `example_test.go`:
`Example_inProcessClient`, and `Example_inProcessClient_autoCreateTable` (which sets
`AutoCreateTable: true` so the embedding provisions its own table on first use). In short:

```go
client, closer, err := redimos.NewInProcessClient(ddb, redimos.Options{
    Table:   "redis-data",
    MultiDB: true,
})
if err != nil {
    log.Fatal(err)
}
defer closer.Close()

ctx := context.Background()
client.Set(ctx, "greeting", "hello", 0)
val, _ := client.Get(ctx, "greeting").Result() // "hello"

client.HSet(ctx, "user:1", "name", "ada") // Redis 3.2 HSET: one field/value per call
name, _ := client.HGet(ctx, "user:1", "name").Result() // "ada"

client.Del(ctx, "greeting", "user:1") // synchronous: members reclaimed before Del returns
```

## Notes / limitations

- The client speaks **RESP2** (`Protocol: 2`) with `DisableIdentity: true` so it does
  not depend on `HELLO` / `CLIENT SETINFO` (which redimos declines like Redis 3.2).
- The transport is a buffered in-memory conn (not `net.Pipe`): go-redis pipelines its
  connection setup, and `net.Pipe`'s synchronous/unbuffered writes would deadlock. The
  buffered conn's writes never block, so pipelining is safe.
- Because deletes are synchronous, a `DEL` of a very large collection does its member
  reclamation on the calling goroutine — sized like the TCP binary's per-batch
  `DeleteMembers`, but not rate-limited or backgrounded. For workloads that delete
  huge keys and need the reclamation off the request path, prefer the TCP proxy's
  async lazy-delete.

# Conditional-write retry optimization

Base: v2.61.0-equivalent tree after reverting c49d867.

The CAS paths for String/Hash increments and APPEND/SETRANGE share RetryCAS. The
first attempt is immediate. Only conflicts retry, up to 50 attempts. Full jitter
starts at 0–5ms, doubles to a 0–100ms cap; the final failed attempt does not
sleep. With 49 waits, expected cumulative wait is 2.278s, maximum 4.555s,
excluding backend requests. The parameter set remains a benchmark candidate, not
production acceptance.

In the default `cas` mode, integer increments retain Binary output and compare
against the original stored AttributeValue without an extra read before CAS. A
Number read is therefore compared as that original Number, not reconstructed as
Binary. Connection closure in the embedded transport cancels backend context and
future retries. TCP behavior and default total timeout are unchanged.

## Counter modes

`-counter-mode=cas|native` and embedded `Options.CounterMode` select the counter
implementation per Store. The CLI default and embedded empty value are `cas`;
any other value is rejected before serving resources are created.

`native` accelerates only INCR, DECR, INCRBY, DECRBY, and HINCRBY. On an absent
value or a native Number value it issues DynamoDB `ADD` with a condition that
allows absence, or requires Number type plus current-value bounds that keep the
result in int64. This is not an old-value equality CAS, so concurrent native
increments do not fail because another writer changed the old value.

`ReturnValues=UPDATED_OLD` reports whether a Hash field existed and supplies its
exact pre-update integer. HINCRBY can therefore report `isNew` without an
unprotected pre-read: HLEN and `meta.cnt` increase exactly once for a new field
and stay unchanged for an existing field.

A Binary value or a failed native condition enters the existing strict CAS path,
which preserves Redis integer errors and overflow behavior. A successful integer
CAS fallback writes Number in native mode (Binary in CAS mode), allowing later
increments to use ADD. INCRBYFLOAT and HINCRBYFLOAT always retain Binary CAS.
Binary integer fallbacks, floating-point increments, APPEND/SETRANGE, and other
RMW paths can still contend and retry; native mode does not remove all CAS.

## Binary and Number representations

Both modes read String and Hash Binary (`B`) values as their original bytes and
Number (`N`) values as decimal text. Conditional writes retain the original B or
N AttributeValue for comparison.

| Writer | CAS mode `val` | Native mode `val` |
| --- | --- | --- |
| SET/HSET/GETSET/APPEND/SETRANGE | B | B |
| Integer increment on an absent key/field | B | N |
| Integer CAS fallback | B | N |
| INCRBYFLOAT/HINCRBYFLOAT | B | B |

The native fast-path contract covers Number values produced through redimos'
integer counters; it does not claim compatibility with arbitrary externally
written Number values.

## Rollout and rollback

Deploy the N-aware build with `cas` first, then enable `native`. Once native mode
has produced Number values, roll back only to an N-aware CAS build. An older
Binary-only build is not a compatible rollback target. N-aware CAS preserves
reads, integer and floating-point increments, and ordinary String RMW across the
mode switch.

Cancellation cannot undo committed writes; lost responses leave results unknown.
go-redis defaults remain: 3s read timeout, 4s pool wait, 3 retries. Pool timeout
before send differs from response timeout after send. Non-idempotent command
replay may apply an increment twice. Applications should collect PoolStats and
command latency/error hooks. Full concurrency, cancellation, type compatibility
and observability acceptance is required before release. No release or deployment
is included in this change.

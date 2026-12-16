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

For INCR, DECR, INCRBY, DECRBY, and HINCRBY, `native` issues DynamoDB `ADD` when
the value is absent or an unmarked Number and current-value bounds keep the
result in int64. Finite, nonzero INCRBYFLOAT/HINCRBYFLOAT deltas also use ADD on
absent or Number values. These are not old-value equality CAS operations, so
concurrent native increments do not fail because another writer changed the old
value.

`ReturnValues=UPDATED_OLD` reports whether a Hash field existed and supplies its
exact pre-update value. Hash commands can therefore report `isNew` without an
unprotected pre-read: HLEN and `meta.cnt` increase exactly once for a new field
and stay unchanged for an existing field.

A Binary value, a marked float on the integer path, or a failed native condition
enters the existing strict CAS path, which preserves Redis errors and overflow
behavior. Successful integer and finite-float CAS fallbacks write Number in
native mode (integer CAS remains Binary in CAS mode). Integer fallback removes
`nf` in the same conditional write, allowing the next integer to use native ADD.
Float Number writes carry a fresh 16-byte random `nf` generation marker so
integer ADD cannot alter a fractional value before strict integer validation
rejects it. Zero/nonfinite deltas, DynamoDB range/precision errors,
APPEND/SETRANGE, and other RMW paths can still contend and retry; native mode
does not remove all CAS.

Float ADD returns Redis-formatted decimal text. A second best-effort conditional
SET normalizes the stored Number when formatting changes its numeric value. The
condition matches both the exact sum and the ADD's generation marker; later
writes replace or remove that marker, so an old normalization cannot overwrite
them even if the numeric value later returns to the same exact sum. CAS
performs float64 addition on every attempt, while native ADD accumulates
DynamoDB decimal Numbers, so their last digits can differ after repeated
operations. Redis long double, Go float64, and DynamoDB's 38-digit decimal Number
cannot be made fully equivalent across all precision and range boundaries.

## Binary and Number representations

Both modes read String and Hash Binary (`B`) values as their original bytes.
Number (`N`) values that are valid int64 retain their exact decimal text; other
Numbers use Redis-style float formatting. Conditional writes retain the original
B or N AttributeValue for comparison.

| Writer | CAS mode `val` | Native mode `val` |
| --- | --- | --- |
| SET/HSET/GETSET/APPEND/SETRANGE | B | B |
| Integer increment on an absent key/field | B | N |
| Integer CAS fallback | B | N |
| Finite INCRBYFLOAT/HINCRBYFLOAT fast path | B | N + `nf` |
| Finite float CAS fallback | B | N + `nf` |
| Non-finite HINCRBYFLOAT | B | B |

The native fast-path contract does not claim complete Redis equivalence for
arbitrary externally written Number values.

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

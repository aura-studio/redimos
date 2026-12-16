package storage

import (
	"context"
	"math"
	"strconv"
	"strings"

	redimo "github.com/aura-studio/redimo/v2"
)

func originalScalar(rv redimo.ReturnValue, oldVal []byte, exists bool) redimo.Value {
	if exists {
		return rv
	}
	return redimo.BytesValue{B: oldVal}
}

func (s *redimoStore) integerValue(value int64) redimo.Value {
	if s.counterMode == CounterModeNative {
		return redimo.IntValue{I: value}
	}
	return redimo.BytesValue{B: []byte(strconv.FormatInt(value, 10))}
}

func (s *redimoStore) GetString(ctx context.Context, pk string) ([]byte, bool, error) {
	rv, err := s.client.WithContext(ctx).GET(pk)
	if err != nil || rv.Empty() {
		return nil, false, err
	}

	return scalarBytes(rv), true, nil
}

func (s *redimoStore) GetStringState(ctx context.Context, pk string) (StringValueState, error) {
	rv, err := s.client.WithContext(ctx).GET(pk)
	if err != nil {
		return StringValueState{}, err
	}
	if rv.Empty() {
		return StringValueState{}, nil
	}
	return StringValueState{Bytes: scalarBytes(rv), Original: rv, Exists: true}, nil
}

func (s *redimoStore) MGetStrings(ctx context.Context, pks []string) (map[string][]byte, error) {
	// BatchGET issues one DynamoDB BatchGetItem per 100 partition keys (chunking and
	// UnprocessedKeys retry are handled inside the fork), de-duplicates keys, and
	// returns a value only for pks that have a value item — so this is a true batched
	// read, not the former per-key GET fan-out (one RPC per key). Per-key existence /
	// expiry / type filtering is the caller's job (the MGET handler passes only live
	// String pks). Missing keys are simply absent from the map. It is NOT the
	// transactional MGET (TransactGetItems): a plain multi-get needs no cross-key
	// atomicity and BatchGetItem is cheaper and chunk-friendly.
	rvs, err := s.client.WithContext(ctx).BatchGET(pks...)
	if err != nil {
		return nil, err
	}

	vals := make(map[string][]byte, len(rvs))
	for pk, rv := range rvs {
		if !rv.Empty() {
			vals[pk] = scalarBytes(rv)
		}
	}

	return vals, nil
}

func (s *redimoStore) SetString(ctx context.Context, pk string, val []byte) error {
	// Store the value as binary to keep Redis' strings binary-safe. The SET is
	// unconditional; NX/XX/type conditions are decided by the meta layer before this
	// call.
	_, err := s.client.WithContext(ctx).SET(pk, redimo.BytesValue{B: val})
	return err
}

func (s *redimoStore) GetSetString(ctx context.Context, pk string, val []byte) ([]byte, bool, error) {
	old, err := s.client.WithContext(ctx).GETSET(pk, redimo.BytesValue{B: val})
	if err != nil || old.Empty() {
		return nil, false, err
	}

	return scalarBytes(old), true, nil
}

func (s *redimoStore) SetStringIfEquals(ctx context.Context, pk string, newVal, oldVal []byte, oldExists bool) (bool, error) {
	return s.client.WithContext(ctx).SETCAS(pk, redimo.BytesValue{B: newVal}, redimo.BytesValue{B: oldVal}, oldExists)
}

func (s *redimoStore) SetStringIfStateEquals(ctx context.Context, pk string, newVal []byte, old StringValueState) (bool, error) {
	return s.client.WithContext(ctx).SETCAS(pk, redimo.BytesValue{B: newVal}, originalScalar(old.Original, old.Bytes, old.Exists), old.Exists)
}

func (s *redimoStore) IncrBy(ctx context.Context, pk string, delta int64) (newVal int64, err error) {
	if s.counterMode == CounterModeNative && s.native != nil {
		newVal, applied, err := s.native.addString(ctx, pk, delta)
		if err != nil || applied {
			return newVal, err
		}
	}

	// Read-modify-write reconciliation (see the Store interface doc): read the
	// current binary value, parse it as a Redis integer, apply the delta, and store
	// the decimal result back as the same binary attribute GET reads. The write is
	// a compare-and-set conditional on the value the read observed, retried by
	// casRetry, so two connections incrementing the same key concurrently cannot
	// lose an update — the loser's condition fails and it re-reads and re-applies
	// its delta on top of the winner's value (requirements 16.3, 16.4). A run that
	// exhausts the retry bound surfaces ErrRMWMaxRetries (from casRetry), with
	// newVal left at its zero value.
	cl := s.client.WithContext(ctx)
	err = RetryCAS(ctx, func() (bool, error) {
		rv, gerr := cl.GET(pk)
		if gerr != nil {
			return false, gerr
		}

		var cur int64
		oldExists := !rv.Empty()
		var oldVal []byte
		if oldExists {
			oldVal = scalarBytes(rv)
			cur, gerr = parseStoredInt(oldVal)
			if gerr != nil {
				return false, gerr
			}
		}

		if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
			return false, ErrIncrOverflow
		}
		next := cur + delta

		original := originalScalar(rv, oldVal, oldExists)
		var ok bool
		var serr error
		if s.counterMode == CounterModeNative && s.native != nil {
			ok, serr = s.native.setStringInteger(ctx, pk, next, original.ToAV(), oldExists)
		} else {
			ok, serr = cl.SETCAS(pk, s.integerValue(next), original, oldExists)
		}
		if serr != nil {
			return false, serr
		}
		if ok {
			newVal = next
		}

		return ok, nil
	})

	return newVal, err
}

func (s *redimoStore) IncrByFloat(ctx context.Context, pk string, delta float64) (newVal []byte, err error) {
	if s.counterMode == CounterModeNative && s.native != nil {
		newVal, applied, err := s.native.addStringFloat(ctx, pk, delta)
		if err != nil || applied {
			return newVal, err
		}
	}

	// Read-modify-write reconciliation as for IncrBy, driven by the same casRetry
	// compare-and-set loop so concurrent INCRBYFLOAT on one key cannot lose an update
	// (requirements 16.3, 16.4).
	cl := s.client.WithContext(ctx)
	err = RetryCAS(ctx, func() (bool, error) {
		rv, gerr := cl.GET(pk)
		if gerr != nil {
			return false, gerr
		}

		var cur float64
		oldExists := !rv.Empty()
		var oldVal []byte
		if oldExists {
			oldVal = scalarBytes(rv)
			cur, gerr = parseStoredFloat(oldVal)
			if gerr != nil {
				return false, gerr
			}
		}

		next := cur + delta
		if math.IsNaN(next) || math.IsInf(next, 0) {
			return false, ErrIncrNaNOrInfinity
		}

		out := formatRedisFloat(next)
		original := originalScalar(rv, oldVal, oldExists)
		var ok bool
		var serr error
		if s.counterMode == CounterModeNative && s.native != nil {
			ok, serr = s.native.setStringNumber(ctx, pk, out, original.ToAV(), oldExists)
			if isValidationException(serr) {
				ok, serr = cl.SETCAS(pk, redimo.BytesValue{B: out}, original, oldExists)
			}
		} else {
			ok, serr = cl.SETCAS(pk, redimo.BytesValue{B: out}, original, oldExists)
		}
		if serr != nil {
			return false, serr
		}
		if ok {
			newVal = out
		}

		return ok, nil
	})

	return newVal, err
}

// parseStoredInt parses a stored String value as a base-10 signed 64-bit integer
// using the same strict rules as the command layer's argument parser (Redis
// string2ll): the empty string, a leading '+', a leading zero on a multi-digit
// number, surrounding/embedded whitespace, and out-of-range values are all
// rejected. On any violation it returns ErrNotInteger so IncrBy can surface the
// Redis "value is not an integer or out of range" reply.
func parseStoredInt(b []byte) (int64, error) {
	n := len(b)
	if n == 0 {
		return 0, ErrNotInteger
	}
	if n == 1 && b[0] == '0' {
		return 0, nil
	}

	i := 0
	negative := false
	if b[0] == '-' {
		negative = true
		i = 1
		if i == n {
			return 0, ErrNotInteger
		}
	}
	if b[i] < '1' || b[i] > '9' {
		return 0, ErrNotInteger
	}

	var v uint64 = uint64(b[i] - '0')
	i++
	for ; i < n; i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, ErrNotInteger
		}
		d := uint64(c - '0')
		if v > (math.MaxUint64-d)/10 {
			return 0, ErrNotInteger
		}
		v = v*10 + d
	}

	const maxAbs = uint64(math.MaxInt64)
	const minAbs = uint64(math.MaxInt64) + 1
	if negative {
		if v > minAbs {
			return 0, ErrNotInteger
		}
		if v == minAbs {
			return math.MinInt64, nil
		}
		return -int64(v), nil
	}
	if v > maxAbs {
		return 0, ErrNotInteger
	}
	return int64(v), nil
}

// parseStoredFloat parses a stored String value as a float64 with Redis'
// INCRBYFLOAT semantics: valid finite or infinite decimals/exponents are
// accepted, NaN is rejected, and any surrounding whitespace or trailing garbage
// is rejected (strconv.ParseFloat enforces full consumption). On failure it
// returns ErrNotFloat.
func parseStoredFloat(b []byte) (float64, error) {
	// A stored empty-string value reads back as 0.0 for INCRBYFLOAT/HINCRBYFLOAT, matching
	// Redis' strtod (SET k ""; INCRBYFLOAT k 1 -> 1). Mirrors command.ParseFloat's empty
	// short-circuit so an increment argument and a stored value validate identically.
	if len(b) == 0 {
		return 0, nil
	}
	s := string(b)
	// Match Redis' strtod, not Go's strconv: reject Go-style underscore digit separators
	// ("1_000") that strtod does not accept, and accept a hex integer constant without the
	// binary 'p' exponent that strtod does ("0x10" -> 16). This must mirror the command-layer
	// ParseFloat so a stored value and an increment argument are validated identically.
	if strings.IndexByte(s, '_') >= 0 {
		return 0, ErrNotFloat
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		if hf, ok := parseHexNoExpStored(s); ok {
			f = hf
		} else {
			return 0, ErrNotFloat
		}
	}
	if math.IsNaN(f) {
		return 0, ErrNotFloat
	}
	return f, nil
}

// parseHexNoExpStored accepts a strtod-style hex float constant lacking the binary 'p'
// exponent Go requires — both hex integers ("0x1f") and hex fractions ("0x1.8" -> 1.5) —
// by appending "p0" and re-parsing; ok=false only when a 'p'/'P' exponent is already
// present or it is not a hex constant. Mirrors command.parseHexNoExp for the stored-value
// INCRBYFLOAT/HINCRBYFLOAT read path.
func parseHexNoExpStored(s string) (float64, bool) {
	body := s
	if len(body) > 0 && (body[0] == '+' || body[0] == '-') {
		body = body[1:]
	}
	if len(body) < 3 || body[0] != '0' || (body[1] != 'x' && body[1] != 'X') {
		return 0, false
	}
	if strings.ContainsAny(body, "pP") {
		return 0, false
	}
	f, err := strconv.ParseFloat(s+"p0", 64)
	return f, err == nil
}

// formatRedisFloat renders f the way Redis formats an INCRBYFLOAT / HINCRBYFLOAT
// reply (and the value it stores): ld2string(LD_STR_HUMAN) = "%.17Lf" on a *long
// double* accumulator, with trailing zeros and any trailing '.' trimmed.
//
// redimos accumulates in float64, not long double, so a straight float64 "%.17f"
// surfaces float64's ~16-significant-digit binary noise at the 17th decimal place
// ("0.1" -> "0.10000000000000001", "3.3" -> "3.29999999999999982") whereas the long
// double's representation error lies beyond 17 decimals and trims clean ("0.1",
// "3.3"). The shortest round-tripping float64 form reproduces the long double's
// trimmed "%.17Lf" output for every value whose two representations agree to <= 17
// fractional digits — i.e. all human-entered decimals — so we prefer it. Only for
// sub-1e-17 magnitudes does the shortest form print MORE than 17 fractional digits
// (1e-20 -> "0.00000000000000000001"), where Redis instead rounds to 17 fixed
// decimals (1e-20 -> "0", 9e-18 -> "0.00000000000000001"); there we fall back to
// "%.17f" + trim to reproduce that rounding.
//
// Residual float64-vs-long-double divergence survives only for genuinely
// >17-significant-digit values (1234.5678 -> long double "...79999999999999997"),
// accumulation drift (0.1+0.1+0.1 float64 = 0.30000000000000004), and the exact
// 17th/18th-decimal rounding boundary (5e-18 -> long double "0" vs float64
// "0.00000000000000001"). Those are the accepted §4.1 floor. This is distinct from
// ZSCORE's "%.17g" significant-digit formatting (see formatScore).
func formatRedisFloat(f float64) []byte {
	// Non-finite results: Redis' ld2string special-cases +Inf/-Inf to "inf"/"-inf",
	// and a NaN falls through its "%.17Lf" to glibc's "-nan". Only HINCRBYFLOAT ever
	// reaches here with a non-finite value — INCRBYFLOAT rejects those before formatting
	// (its store guard stays), matching Redis' incrbyfloatCommand isnan/isinf check that
	// hincrbyfloatCommand lacks.
	if math.IsInf(f, 1) {
		return []byte("inf")
	}
	if math.IsInf(f, -1) {
		return []byte("-inf")
	}
	if math.IsNaN(f) {
		return []byte("-nan")
	}
	if short := strconv.FormatFloat(f, 'f', -1, 64); fractionalDigits(short) <= 17 {
		return []byte(short)
	}
	s := strconv.FormatFloat(f, 'f', 17, 64)
	if strings.ContainsRune(s, '.') {
		s = strings.TrimRight(s, "0")
		s = strings.TrimRight(s, ".")
	}
	return []byte(s)
}

// fractionalDigits counts the digits after the decimal point in a plain (non-
// exponent) decimal string such as strconv.FormatFloat(_, 'f', ...) produces; it
// returns 0 when there is no fractional part.
func fractionalDigits(s string) int {
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		return len(s) - dot - 1
	}
	return 0
}

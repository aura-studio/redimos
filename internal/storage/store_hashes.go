package storage

import (
	"context"
	"math"

	redimo "github.com/aura-studio/redimo/v2"
)

// --- Hash data operations (task 13.1) --------------------------------------
//
// Ordinary field values are stored as opaque Binary attributes; native integer
// counters use Number attributes, and scalarBytes exposes both as decimal bytes.
// Whole-partition reads
// (HGetAll/HKeys/HVals) exclude the reserved meta item (sk == redimo.MetaSK) so
// it is never surfaced as a hash field.

func (s *redimoStore) HSet(ctx context.Context, pk string, fields []HField) (int, error) {
	// Build a field->Value map (binary values) and hand it to the fork's HSET,
	// which reports the fields that were newly created via ReturnValue ALL_OLD
	// (an item with no prior attributes was new). The count of newly-created
	// fields is the net cnt delta the caller applies to meta.
	if len(fields) == 0 {
		return 0, nil
	}

	m := make(map[string]redimo.Value, len(fields))
	for _, f := range fields {
		m[f.Field] = redimo.BytesValue{B: f.Value}
	}

	newly, err := s.client.WithContext(ctx).HSET(pk, m)
	if err != nil {
		return 0, err
	}

	return len(newly), nil
}

func (s *redimoStore) HSetNX(ctx context.Context, pk, field string, val []byte) (bool, error) {
	// HSETNX conditions on attribute_not_exists(pk), so ok reports whether the field
	// was created.
	return s.client.WithContext(ctx).HSETNX(pk, field, redimo.BytesValue{B: val})
}

func (s *redimoStore) HGet(ctx context.Context, pk, field string) ([]byte, bool, error) {
	rv, err := s.client.WithContext(ctx).HGET(pk, field)
	if err != nil || rv.Empty() {
		return nil, false, err
	}

	return scalarBytes(rv), true, nil
}

func (s *redimoStore) HMGet(ctx context.Context, pk string, fields []string) (map[string][]byte, error) {
	// Only present fields are returned; the caller renders a missing field as a null
	// bulk string in request order.
	if len(fields) == 0 {
		return map[string][]byte{}, nil
	}

	rvs, err := s.client.WithContext(ctx).HMGET(pk, fields...)
	if err != nil {
		return nil, err
	}

	out := make(map[string][]byte, len(rvs))
	for f, rv := range rvs {
		if !rv.Empty() {
			out[f] = scalarBytes(rv)
		}
	}

	return out, nil
}

func (s *redimoStore) HGetAll(ctx context.Context, pk string) ([]HField, error) {
	// The fork's HGETALL already excludes the reserved meta item BY ITS SORT-KEY
	// PREFIX (0x02), so a user field literally named "#meta" (stored under the member
	// prefix 0x01) IS returned. We must NOT additionally filter by the decoded string
	// "#meta" here — that would drop the legitimate field (Redis keeps it).
	all, err := s.client.WithContext(ctx).HGETALL(pk)
	if err != nil {
		return nil, err
	}

	out := make([]HField, 0, len(all))
	for field, rv := range all {
		out = append(out, HField{Field: field, Value: scalarBytes(rv)})
	}

	return out, nil
}

func (s *redimoStore) HKeys(ctx context.Context, pk string) ([]string, error) {
	// Derived from HGetAll so the meta-item filtering is applied once.
	fields, err := s.HGetAll(ctx, pk)
	if err != nil {
		return nil, err
	}

	keys := make([]string, 0, len(fields))
	for _, f := range fields {
		keys = append(keys, f.Field)
	}

	return keys, nil
}

func (s *redimoStore) HVals(ctx context.Context, pk string) ([][]byte, error) {
	// Derived from HGetAll so the meta-item filtering is applied once.
	fields, err := s.HGetAll(ctx, pk)
	if err != nil {
		return nil, err
	}

	vals := make([][]byte, 0, len(fields))
	for _, f := range fields {
		vals = append(vals, f.Value)
	}

	return vals, nil
}

func (s *redimoStore) HDel(ctx context.Context, pk string, fields []string) (int, error) {
	// The fork's HDEL returns the fields that actually existed and were removed (a
	// field deleted twice counts once), so its length is the removal count the caller
	// negates into the cnt delta.
	if len(fields) == 0 {
		return 0, nil
	}

	deleted, err := s.client.WithContext(ctx).HDEL(pk, fields...)
	if err != nil {
		return 0, err
	}

	return len(deleted), nil
}

func (s *redimoStore) HExists(ctx context.Context, pk, field string) (bool, error) {
	return s.client.WithContext(ctx).HEXISTS(pk, field)
}

func (s *redimoStore) HStrlen(ctx context.Context, pk, field string) (int, error) {
	// Length is derived from the stored bytes; a missing field is length 0.
	rv, err := s.client.WithContext(ctx).HGET(pk, field)
	if err != nil || rv.Empty() {
		return 0, err
	}

	return len(scalarBytes(rv)), nil
}

func (s *redimoStore) HIncrBy(ctx context.Context, pk, field string, delta int64) (newVal int64, isNew bool, err error) {
	if s.counterMode == CounterModeNative && s.native != nil {
		newVal, isNew, applied, err := s.native.addHash(ctx, pk, field, delta)
		if err != nil || applied {
			return newVal, isNew, err
		}
	}

	// Read-modify-write reconciliation driven by a compare-and-set retry loop,
	// mirroring the String INCR family (IncrBy): HGET the current binary field
	// value, parse it as a Redis integer, apply the delta, and conditionally HSET
	// the decimal result on the value the read observed. Two connections
	// incrementing the same field concurrently cannot lose an update — the loser's
	// HSETCAS condition fails and casRetry re-reads and re-applies its delta on the
	// winner's value (requirements 16.3, 16.4). isNew reports whether this call
	// created the field so the caller bumps cnt only for a brand-new field; it
	// reflects the pre-state observed on the winning attempt. A run that exhausts
	// the retry bound surfaces ErrRMWMaxRetries.
	cl := s.client.WithContext(ctx)
	err = RetryCAS(ctx, func() (bool, error) {
		rv, gerr := cl.HGET(pk, field)
		if gerr != nil {
			return false, gerr
		}

		existed := !rv.Empty()
		var (
			cur    int64
			oldVal []byte
		)
		if existed {
			oldVal = scalarBytes(rv)
			cur, gerr = parseStoredInt(oldVal)
			if gerr != nil {
				return false, ErrHashNotInteger
			}
		}

		if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
			return false, ErrIncrOverflow
		}
		next := cur + delta

		original := originalScalar(rv, oldVal, existed)
		var ok bool
		var serr error
		if s.counterMode == CounterModeNative && s.native != nil {
			ok, serr = s.native.setHashInteger(ctx, pk, field, next, original.ToAV(), existed)
		} else {
			ok, serr = cl.HSETCAS(pk, field, s.integerValue(next), original, existed)
		}
		if serr != nil {
			return false, serr
		}
		if ok {
			newVal = next
			isNew = !existed
		}

		return ok, nil
	})

	return newVal, isNew, err
}

func (s *redimoStore) HIncrByFloat(ctx context.Context, pk, field string, delta float64) (newVal []byte, isNew bool, err error) {
	if s.counterMode == CounterModeNative && s.native != nil {
		newVal, isNew, applied, err := s.native.addHashFloat(ctx, pk, field, delta)
		if err != nil || applied {
			return newVal, isNew, err
		}
	}

	// Read-modify-write reconciliation as for HIncrBy: the HGET → HSETCAS
	// compare-and-set loop makes concurrent HINCRBYFLOAT on one field lose no update
	// (requirements 16.3, 16.4).
	cl := s.client.WithContext(ctx)
	err = RetryCAS(ctx, func() (bool, error) {
		rv, gerr := cl.HGET(pk, field)
		if gerr != nil {
			return false, gerr
		}

		existed := !rv.Empty()
		var (
			cur    float64
			oldVal []byte
		)
		if existed {
			oldVal = scalarBytes(rv)
			cur, gerr = parseStoredFloat(oldVal)
			if gerr != nil {
				return false, ErrHashNotFloat
			}
		}

		// Unlike incrbyfloatCommand, Redis 3.2's hincrbyfloatCommand has NO isnan/isinf
		// result check: HINCRBYFLOAT accepts an inf/-inf increment (and an inf+(-inf) NaN
		// result), storing "inf"/"-inf"/"-nan" as the field value. formatRedisFloat renders
		// those; parseStoredFloat then rejects reading a "-nan" field back (mirroring
		// string2ld), so a further HINCRBYFLOAT on it errors just as Redis does.
		next := cur + delta

		out := formatRedisFloat(next)
		original := originalScalar(rv, oldVal, existed)
		var ok bool
		var serr error
		if s.counterMode == CounterModeNative && s.native != nil && !math.IsNaN(next) && !math.IsInf(next, 0) {
			ok, serr = s.native.setHashNumber(ctx, pk, field, out, original.ToAV(), existed)
			if isValidationException(serr) {
				ok, serr = cl.HSETCAS(pk, field, redimo.BytesValue{B: out}, original, existed)
			}
		} else {
			ok, serr = cl.HSETCAS(pk, field, redimo.BytesValue{B: out}, original, existed)
		}
		if serr != nil {
			return false, serr
		}
		if ok {
			newVal = out
			isNew = !existed
		}

		return ok, nil
	})

	return newVal, isNew, err
}

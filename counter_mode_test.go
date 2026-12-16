package redimos_test

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aura-studio/redimos/v2"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/redis/go-redis/v9"
)

func TestNewClientRejectsInvalidCounterMode(t *testing.T) {
	for _, mode := range []string{"invalid", "CAS"} {
		t.Run(mode, func(t *testing.T) {
			client, closer, err := newEmbeddedClient(nil, redimos.Options{
				Table:       "must-not-be-accessed",
				CounterMode: mode,
				AutoCreate:  true,
			})
			if err == nil {
				_ = client.Close()
				_ = closer.Close()
				t.Fatal("want an error")
			}
			want := fmt.Sprintf("redimos: Options.CounterMode must be cas|native, got %q", mode)
			if err.Error() != want {
				t.Fatalf("error = %q, want %q", err, want)
			}
			if client != nil || closer != nil {
				t.Fatalf("client = %v, closer = %v; want nil, nil", client, closer)
			}
		})
	}
}

func TestNewClientCounterMode(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)

	for _, tc := range []struct {
		name       string
		mode       string
		wantNative bool
	}{
		{name: "default"},
		{name: "cas", mode: "cas"},
		{name: "native", mode: "native", wantNative: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, closer, err := newEmbeddedClient(ddb, redimos.Options{
				Table:       table,
				CounterMode: tc.mode,
				AutoCreate:  true,
			})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer closer.Close()
			defer client.Close()

			ctx := context.Background()
			key := fmt.Sprintf("inproc:counter-mode:%s:%d", tc.name, time.Now().UnixNano())
			defer func() { _ = client.Del(ctx, key).Err() }()
			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 1 {
				t.Fatalf("INCR = %d, %v; want 1, nil", got, err)
			}

			out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
				TableName:      aws.String(table),
				ConsistentRead: aws.Bool(true),
				Key: map[string]types.AttributeValue{
					"pk": &types.AttributeValueMemberB{Value: []byte(key)},
					"sk": &types.AttributeValueMemberB{Value: []byte{0}},
				},
			})
			if err != nil {
				t.Fatalf("GetItem: %v", err)
			}
			value, ok := out.Item["val"]
			if !ok {
				t.Fatal("stored item has no val attribute")
			}
			if tc.wantNative {
				number, ok := value.(*types.AttributeValueMemberN)
				if !ok || number.Value != "1" {
					t.Fatalf("native counter val = %T(%v); want Number 1", value, value)
				}
			} else {
				binary, ok := value.(*types.AttributeValueMemberB)
				if !ok || string(binary.Value) != "1" {
					t.Fatalf("CAS counter val = %T(%v); want Binary 1", value, value)
				}
			}
		})
	}
}

func TestCounterCommandSemantics(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)

	for _, mode := range []string{"cas", "native"} {
		t.Run(mode, func(t *testing.T) {
			client, closer, err := newEmbeddedClient(ddb, redimos.Options{Table: table, CounterMode: mode})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer closer.Close()
			defer client.Close()

			ctx := context.Background()
			prefix := fmt.Sprintf("inproc:counter-semantics:%s:%d", mode, time.Now().UnixNano())
			key := prefix + ":string"
			keys := []string{key, prefix + ":overflow", prefix + ":underflow", prefix + ":bad", prefix + ":float", prefix + ":wrong", prefix + ":expired", prefix + ":hash"}
			defer func() { _ = client.Del(ctx, keys...).Err() }()

			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 1 {
				t.Fatalf("INCR missing = %d, %v; want 1, nil", got, err)
			}
			if got, err := client.IncrBy(ctx, key, 4).Result(); err != nil || got != 5 {
				t.Fatalf("INCRBY = %d, %v; want 5, nil", got, err)
			}
			if got, err := client.Decr(ctx, key).Result(); err != nil || got != 4 {
				t.Fatalf("DECR = %d, %v; want 4, nil", got, err)
			}
			if got, err := client.DecrBy(ctx, key, 2).Result(); err != nil || got != 2 {
				t.Fatalf("DECRBY = %d, %v; want 2, nil", got, err)
			}
			if got, err := client.Append(ctx, key, "1").Result(); err != nil || got != 2 {
				t.Fatalf("APPEND Number = %d, %v; want length 2, nil", got, err)
			}
			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 22 {
				t.Fatalf("INCR after APPEND = %d, %v; want 22, nil", got, err)
			}
			if got, err := client.SetRange(ctx, key, 1, "3").Result(); err != nil || got != 2 {
				t.Fatalf("SETRANGE Number = %d, %v; want length 2, nil", got, err)
			}
			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 24 {
				t.Fatalf("INCR after SETRANGE = %d, %v; want 24, nil", got, err)
			}
			if got, err := client.GetSet(ctx, key, "7").Result(); err != nil || got != "24" {
				t.Fatalf("GETSET Number = %q, %v; want 24, nil", got, err)
			}
			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 8 {
				t.Fatalf("INCR after GETSET = %d, %v; want 8, nil", got, err)
			}
			values, err := client.MGet(ctx, key).Result()
			if err != nil || len(values) != 1 || values[0] != "8" {
				t.Fatalf("MGET Number = %v, %v; want [8], nil", values, err)
			}
			if got, err := client.IncrByFloat(ctx, key, 0.5).Result(); err != nil || got != 8.5 {
				t.Fatalf("INCRBYFLOAT Number = %v, %v; want 8.5, nil", got, err)
			}
			if err := client.Set(ctx, key, "8", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.PExpire(ctx, key, 5*time.Second).Err(); err != nil {
				t.Fatalf("PEXPIRE: %v", err)
			}
			if got, err := client.Incr(ctx, key).Result(); err != nil || got != 9 {
				t.Fatalf("INCR with TTL = %d, %v; want 9, nil", got, err)
			}
			if ttl, err := client.TTL(ctx, key).Result(); err != nil || ttl <= 0 {
				t.Fatalf("TTL after INCR = %v, %v; want positive", ttl, err)
			}

			overflow := prefix + ":overflow"
			if err := client.Set(ctx, overflow, strconv.FormatInt(math.MaxInt64-1, 10), 0).Err(); err != nil {
				t.Fatal(err)
			}
			if got, err := client.Incr(ctx, overflow).Result(); err != nil || got != math.MaxInt64 {
				t.Fatalf("INCR to MaxInt64 = %d, %v", got, err)
			}
			if err := client.Incr(ctx, overflow).Err(); err == nil {
				t.Fatal("INCR MaxInt64 succeeded")
			}
			if got, err := client.Get(ctx, overflow).Result(); err != nil || got != strconv.FormatInt(math.MaxInt64, 10) {
				t.Fatalf("overflow changed value to %q, %v", got, err)
			}
			underflow := prefix + ":underflow"
			if err := client.Set(ctx, underflow, strconv.FormatInt(math.MinInt64, 10), 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.Decr(ctx, underflow).Err(); err == nil {
				t.Fatal("DECR MinInt64 succeeded")
			}
			if got, err := client.Get(ctx, underflow).Result(); err != nil || got != strconv.FormatInt(math.MinInt64, 10) {
				t.Fatalf("underflow changed value to %q, %v", got, err)
			}

			bad := prefix + ":bad"
			if err := client.Set(ctx, bad, "01", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.Incr(ctx, bad).Err(); err == nil {
				t.Fatal("INCR non-canonical integer succeeded")
			}
			if got, err := client.Get(ctx, bad).Result(); err != nil || got != "01" {
				t.Fatalf("failed INCR changed value to %q, %v", got, err)
			}

			floatKey := prefix + ":float"
			if err := client.Set(ctx, floatKey, "1.5", 0).Err(); err != nil {
				t.Fatal(err)
			}
			if got, err := client.IncrByFloat(ctx, floatKey, 0.25).Result(); err != nil || got != 1.75 {
				t.Fatalf("INCRBYFLOAT = %v, %v; want 1.75, nil", got, err)
			}
			if err := client.Incr(ctx, floatKey).Err(); err == nil {
				t.Fatal("integer INCR on float succeeded")
			}

			wrong := prefix + ":wrong"
			if err := client.RPush(ctx, wrong, "element").Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.Incr(ctx, wrong).Err(); err == nil {
				t.Fatal("INCR on List succeeded")
			}

			expired := prefix + ":expired"
			if err := client.Set(ctx, expired, "10", time.Second).Err(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(1100 * time.Millisecond)
			if got, err := client.Incr(ctx, expired).Result(); err != nil || got != 1 {
				t.Fatalf("INCR expired = %d, %v; want 1, nil", got, err)
			}

			hash := prefix + ":hash"
			if got, err := client.HIncrBy(ctx, hash, "counter", 2).Result(); err != nil || got != 2 {
				t.Fatalf("HINCRBY missing = %d, %v; want 2, nil", got, err)
			}
			if got, err := client.HIncrBy(ctx, hash, "counter", -1).Result(); err != nil || got != 1 {
				t.Fatalf("HINCRBY existing = %d, %v; want 1, nil", got, err)
			}
			if got, err := client.HLen(ctx, hash).Result(); err != nil || got != 1 {
				t.Fatalf("HLEN = %d, %v; want 1, nil", got, err)
			}
			if got, err := client.HGet(ctx, hash, "counter").Result(); err != nil || got != "1" {
				t.Fatalf("HGET Number = %q, %v; want 1, nil", got, err)
			}
			if got, err := client.HStrLen(ctx, hash, "counter").Result(); err != nil || got != 1 {
				t.Fatalf("HSTRLEN Number = %d, %v; want 1, nil", got, err)
			}
			if err := client.HSet(ctx, hash, "counter", "9").Err(); err != nil {
				t.Fatal(err)
			}
			if got, err := client.HIncrBy(ctx, hash, "counter", 1).Result(); err != nil || got != 10 {
				t.Fatalf("HINCRBY after HSET = %d, %v; want 10, nil", got, err)
			}
			all, err := client.HGetAll(ctx, hash).Result()
			if err != nil || all["counter"] != "10" {
				t.Fatalf("HGETALL Number = %v, %v; want counter=10", all, err)
			}
			if got, err := client.HMGet(ctx, hash, "counter").Result(); err != nil || len(got) != 1 || got[0] != "10" {
				t.Fatalf("HMGET Number = %v, %v; want [10]", got, err)
			}
			if got, err := client.HVals(ctx, hash).Result(); err != nil || len(got) != 1 || got[0] != "10" {
				t.Fatalf("HVALS Number = %v, %v; want [10]", got, err)
			}
			if got, _, err := client.HScan(ctx, hash, 0, "", 0).Result(); err != nil || len(got) != 2 || got[0] != "counter" || got[1] != "10" {
				t.Fatalf("HSCAN Number = %v, %v; want [counter 10]", got, err)
			}
			if got, err := client.HIncrByFloat(ctx, hash, "counter", 0.5).Result(); err != nil || got != 10.5 {
				t.Fatalf("HINCRBYFLOAT = %v, %v; want 10.5, nil", got, err)
			}
			if got, err := client.HLen(ctx, hash).Result(); err != nil || got != 1 {
				t.Fatalf("HLEN after float = %d, %v; want 1, nil", got, err)
			}
			if got, err := client.HDel(ctx, hash, "counter").Result(); err != nil || got != 1 {
				t.Fatalf("HDEL = %d, %v; want 1, nil", got, err)
			}
			if got, err := client.HIncrBy(ctx, hash, "counter", 2).Result(); err != nil || got != 2 {
				t.Fatalf("HINCRBY recreated = %d, %v; want 2, nil", got, err)
			}
			if got, err := client.HLen(ctx, hash).Result(); err != nil || got != 1 {
				t.Fatalf("HLEN after recreate = %d, %v; want 1, nil", got, err)
			}
			if err := client.HSet(ctx, hash, "counter", strconv.FormatInt(math.MaxInt64-1, 10)).Err(); err != nil {
				t.Fatal(err)
			}
			if got, err := client.HIncrBy(ctx, hash, "counter", 1).Result(); err != nil || got != math.MaxInt64 {
				t.Fatalf("HINCRBY to MaxInt64 = %d, %v", got, err)
			}
			if err := client.HIncrBy(ctx, hash, "counter", 1).Err(); err == nil {
				t.Fatal("HINCRBY MaxInt64 succeeded")
			}
			if got, err := client.HGet(ctx, hash, "counter").Result(); err != nil || got != strconv.FormatInt(math.MaxInt64, 10) {
				t.Fatalf("Hash overflow changed value to %q, %v", got, err)
			}
			if err := client.HSet(ctx, hash, "counter", "01").Err(); err != nil {
				t.Fatal(err)
			}
			if err := client.HIncrBy(ctx, hash, "counter", 1).Err(); err == nil {
				t.Fatal("HINCRBY non-canonical integer succeeded")
			}
			if got, err := client.HGet(ctx, hash, "counter").Result(); err != nil || got != "01" {
				t.Fatalf("failed HINCRBY changed value to %q, %v", got, err)
			}
		})
	}
}

func TestCounterModeSwitch(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)
	newClient := func(mode string) *redis.Client {
		client, closer, err := newEmbeddedClient(ddb, redimos.Options{Table: table, CounterMode: mode})
		if err != nil {
			t.Fatalf("NewClient(%s): %v", mode, err)
		}
		t.Cleanup(func() { _ = closer.Close(); _ = client.Close() })
		return client
	}
	native := newClient("native")
	cas := newClient("cas")
	ctx := context.Background()
	prefix := fmt.Sprintf("inproc:counter-switch:%d", time.Now().UnixNano())
	key, hash := prefix+":string", prefix+":hash"
	defer func() { _ = native.Del(ctx, key, hash).Err() }()

	if err := native.Set(ctx, key, "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, err := native.Incr(ctx, key).Result(); err != nil || got != 2 {
		t.Fatalf("native INCR = %d, %v; want 2", got, err)
	}
	if got, err := cas.Get(ctx, key).Result(); err != nil || got != "2" {
		t.Fatalf("CAS GET native Number = %q, %v; want 2", got, err)
	}
	if got, err := cas.Append(ctx, key, "0").Result(); err != nil || got != 2 {
		t.Fatalf("CAS APPEND native Number = %d, %v; want 2", got, err)
	}
	if got, err := cas.Incr(ctx, key).Result(); err != nil || got != 21 {
		t.Fatalf("CAS INCR = %d, %v; want 21", got, err)
	}
	if got, err := native.Incr(ctx, key).Result(); err != nil || got != 22 {
		t.Fatalf("native INCR after CAS = %d, %v; want 22", got, err)
	}

	if got, err := native.HIncrBy(ctx, hash, "field", 2).Result(); err != nil || got != 2 {
		t.Fatalf("native HINCRBY = %d, %v; want 2", got, err)
	}
	if got, err := cas.HIncrBy(ctx, hash, "field", 1).Result(); err != nil || got != 3 {
		t.Fatalf("CAS HINCRBY native Number = %d, %v; want 3", got, err)
	}
	if got, err := native.HIncrBy(ctx, hash, "field", 1).Result(); err != nil || got != 4 {
		t.Fatalf("native HINCRBY after CAS = %d, %v; want 4", got, err)
	}
	if got, err := native.HLen(ctx, hash).Result(); err != nil || got != 1 {
		t.Fatalf("HLEN after switches = %d, %v; want 1", got, err)
	}
}

func TestNativeFloatConcurrent(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)
	client, closer, err := newEmbeddedClient(ddb, redimos.Options{Table: table, CounterMode: "native"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closer.Close(); _ = client.Close() }()
	ctx := context.Background()
	prefix := fmt.Sprintf("inproc:native-float-concurrent:%d", time.Now().UnixNano())
	key, hash := prefix+":string", prefix+":hash"
	defer func() { _ = client.Del(ctx, key, hash).Err() }()

	const workers, iterations = 8, 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for _, kind := range []string{"string", "hash"} {
		kind := kind
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < iterations; j++ {
					var err error
					if kind == "string" {
						err = client.IncrByFloat(ctx, key, 0.1).Err()
					} else {
						err = client.HIncrByFloat(ctx, hash, "field", 0.1).Err()
					}
					if err != nil {
						errCh <- fmt.Errorf("%s float increment: %w", kind, err)
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if t.Failed() {
		return
	}
	want := float64(workers*iterations) / 10
	got, err := client.Get(ctx, key).Float64()
	if err != nil || got != want {
		t.Fatalf("concurrent String float = %v, %v; want %v", got, err, want)
	}
	got, err = client.HGet(ctx, hash, "field").Float64()
	if err != nil || got != want {
		t.Fatalf("concurrent Hash float = %v, %v; want %v", got, err, want)
	}
	if count, err := client.HLen(ctx, hash).Result(); err != nil || count != 1 {
		t.Fatalf("concurrent Hash HLEN = %d, %v; want 1", count, err)
	}
}

func TestNativeFloatCounterSemantics(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)
	newClient := func(mode string) *redis.Client {
		client, closer, err := newEmbeddedClient(ddb, redimos.Options{Table: table, CounterMode: mode})
		if err != nil {
			t.Fatalf("NewClient(%s): %v", mode, err)
		}
		t.Cleanup(func() { _ = closer.Close(); _ = client.Close() })
		return client
	}
	native := newClient("native")
	cas := newClient("cas")
	ctx := context.Background()
	prefix := fmt.Sprintf("inproc:native-float:%d", time.Now().UnixNano())
	key, tiny, hash := prefix+":string", prefix+":tiny", prefix+":hash"
	defer func() { _ = native.Del(ctx, key, tiny, hash).Err() }()

	if got, err := native.IncrByFloat(ctx, key, 1.25).Result(); err != nil || got != 1.25 {
		t.Fatalf("first INCRBYFLOAT = %v, %v", got, err)
	}
	if got, err := native.IncrByFloat(ctx, key, 2.75).Result(); err != nil || got != 4 {
		t.Fatalf("second INCRBYFLOAT = %v, %v; want 4", got, err)
	}
	if got, err := native.Get(ctx, key).Result(); err != nil || got != "4" {
		t.Fatalf("GET normalized Number = %q, %v; want 4", got, err)
	}
	if got, err := cas.Get(ctx, key).Result(); err != nil || got != "4" {
		t.Fatalf("CAS GET native Number = %q, %v; want 4", got, err)
	}
	raw, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberB{Value: []byte(key)},
			"sk": &types.AttributeValueMemberB{Value: []byte{0}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	number, ok := raw.Item["val"].(*types.AttributeValueMemberN)
	if !ok {
		t.Fatalf("float val = %T, want Number", raw.Item["val"])
	}
	if f, err := strconv.ParseFloat(number.Value, 64); err != nil || f != 4 {
		t.Fatalf("physical float = %q, %v; want numeric 4", number.Value, err)
	}
	if marker, ok := raw.Item["nf"].(*types.AttributeValueMemberB); !ok || len(marker.Value) != 16 {
		t.Fatalf("float marker = %T(%v), want 16-byte Binary", raw.Item["nf"], raw.Item["nf"])
	}
	if got, err := cas.IncrByFloat(ctx, key, 0.5).Result(); err != nil || got != 4.5 {
		t.Fatalf("CAS INCRBYFLOAT on native Number = %v, %v; want 4.5", got, err)
	}
	if got, err := native.IncrByFloat(ctx, key, -0.5).Result(); err != nil || got != 4 {
		t.Fatalf("native INCRBYFLOAT after CAS write = %v, %v; want 4", got, err)
	}
	if got, err := native.Incr(ctx, key).Result(); err != nil || got != 5 {
		t.Fatalf("INCR after integral float = %d, %v; want 5", got, err)
	}
	if got, err := native.IncrByFloat(ctx, key, -0.5).Result(); err != nil || got != 4.5 {
		t.Fatalf("INCRBYFLOAT to fraction = %v, %v; want 4.5", got, err)
	}
	if err := native.Incr(ctx, key).Err(); err == nil {
		t.Fatal("INCR fractional Number succeeded")
	}
	if got, err := native.Get(ctx, key).Result(); err != nil || got != "4.5" {
		t.Fatalf("failed INCR changed float to %q, %v", got, err)
	}

	if got, err := native.IncrByFloat(ctx, tiny, 1e-20).Result(); err != nil || got != 0 {
		t.Fatalf("tiny INCRBYFLOAT = %v, %v; want 0", got, err)
	}
	if got, err := native.Get(ctx, tiny).Result(); err != nil || got != "0" {
		t.Fatalf("tiny GET = %q, %v; want 0", got, err)
	}
	if got, err := native.Incr(ctx, tiny).Result(); err != nil || got != 1 {
		t.Fatalf("INCR after rounded tiny = %d, %v; want 1", got, err)
	}

	if got, err := native.HIncrByFloat(ctx, hash, "field", 1.25).Result(); err != nil || got != 1.25 {
		t.Fatalf("first HINCRBYFLOAT = %v, %v", got, err)
	}
	if got, err := native.HIncrByFloat(ctx, hash, "field", 2.75).Result(); err != nil || got != 4 {
		t.Fatalf("second HINCRBYFLOAT = %v, %v; want 4", got, err)
	}
	if got, err := native.HGet(ctx, hash, "field").Result(); err != nil || got != "4" {
		t.Fatalf("HGET normalized Number = %q, %v; want 4", got, err)
	}
	if got, err := native.HLen(ctx, hash).Result(); err != nil || got != 1 {
		t.Fatalf("HLEN after float = %d, %v; want 1", got, err)
	}
	if got, err := cas.HIncrByFloat(ctx, hash, "field", 0.5).Result(); err != nil || got != 4.5 {
		t.Fatalf("CAS HINCRBYFLOAT on native Number = %v, %v; want 4.5", got, err)
	}
	if got, err := native.HIncrByFloat(ctx, hash, "field", -0.5).Result(); err != nil || got != 4 {
		t.Fatalf("native HINCRBYFLOAT after CAS write = %v, %v; want 4", got, err)
	}
	if got, err := native.HIncrBy(ctx, hash, "field", 1).Result(); err != nil || got != 5 {
		t.Fatalf("HINCRBY after integral float = %d, %v; want 5", got, err)
	}
	if got, err := native.HIncrByFloat(ctx, hash, "field", -0.5).Result(); err != nil || got != 4.5 {
		t.Fatalf("HINCRBYFLOAT to fraction = %v, %v; want 4.5", got, err)
	}
	if err := native.HIncrBy(ctx, hash, "field", 1).Err(); err == nil {
		t.Fatal("HINCRBY fractional Number succeeded")
	}
	if got, err := native.HGet(ctx, hash, "field").Result(); err != nil || got != "4.5" {
		t.Fatalf("failed HINCRBY changed float to %q, %v", got, err)
	}
	if got, err := native.HLen(ctx, hash).Result(); err != nil || got != 1 {
		t.Fatalf("HLEN after errors = %d, %v; want 1", got, err)
	}
}

func TestNativeCounterConcurrent(t *testing.T) {
	endpoint, table := ddbEndpoint(t)
	ddb := newDDB(t, endpoint)
	client, closer, err := newEmbeddedClient(ddb, redimos.Options{Table: table, CounterMode: "native"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer closer.Close()
	defer client.Close()

	ctx := context.Background()
	prefix := fmt.Sprintf("inproc:counter-concurrent:%d", time.Now().UnixNano())
	key, hash := prefix+":string", prefix+":hash"
	defer func() { _ = client.Del(ctx, key, hash).Err() }()

	const workers, increments = 8, 10
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range increments {
				if err := client.Incr(ctx, key).Err(); err != nil {
					errs <- fmt.Errorf("INCR: %w", err)
					return
				}
				if err := client.HIncrBy(ctx, hash, "field", 1).Err(); err != nil {
					errs <- fmt.Errorf("HINCRBY: %w", err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	const want = int64(workers * increments)
	if got, err := client.Get(ctx, key).Result(); err != nil || got != strconv.FormatInt(want, 10) {
		t.Fatalf("hot String = %q, %v; want %d", got, err, want)
	}
	if got, err := client.HGet(ctx, hash, "field").Result(); err != nil || got != strconv.FormatInt(want, 10) {
		t.Fatalf("hot Hash field = %q, %v; want %d", got, err, want)
	}
	if got, err := client.HLen(ctx, hash).Result(); err != nil || got != 1 {
		t.Fatalf("hot Hash HLEN = %d, %v; want 1", got, err)
	}

	for _, item := range []struct {
		name string
		pk   string
		sk   []byte
	}{
		{name: "String", pk: key, sk: []byte{0}},
		{name: "Hash", pk: hash, sk: append([]byte{1}, []byte("field")...)},
	} {
		out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
			TableName:      aws.String(table),
			ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberB{Value: []byte(item.pk)},
				"sk": &types.AttributeValueMemberB{Value: item.sk},
			},
		})
		if err != nil {
			t.Fatalf("GetItem hot %s: %v", item.name, err)
		}
		number, ok := out.Item["val"].(*types.AttributeValueMemberN)
		if !ok || number.Value != strconv.FormatInt(want, 10) {
			t.Fatalf("hot %s val = %T(%v); want Number %d", item.name, out.Item["val"], out.Item["val"], want)
		}
	}
	metaOut, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberB{Value: []byte(hash)},
			"sk": &types.AttributeValueMemberB{Value: []byte{2}},
		},
	})
	if err != nil {
		t.Fatalf("GetItem hot Hash meta: %v", err)
	}
	if count, ok := metaOut.Item["cnt"].(*types.AttributeValueMemberN); !ok || count.Value != "1" {
		t.Fatalf("hot Hash meta cnt = %T(%v); want Number 1", metaOut.Item["cnt"], metaOut.Item["cnt"])
	}
}

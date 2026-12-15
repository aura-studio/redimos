package storage

import (
	"context"
	"errors"
	"math"
	"strconv"
	"testing"

	redimo "github.com/aura-studio/redimo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestCounterModeValidation(t *testing.T) {
	if got := NormalizeCounterMode(""); got != CounterModeCAS {
		t.Fatalf("zero mode = %q, want cas", got)
	}
	for _, mode := range []CounterMode{CounterModeCAS, CounterModeNative, ""} {
		if err := ValidateCounterMode("CounterMode", mode); err != nil {
			t.Errorf("ValidateCounterMode(%q): %v", mode, err)
		}
	}
	if err := ValidateCounterMode("CounterMode", "bogus"); err == nil {
		t.Fatal("invalid counter mode succeeded")
	}
}

func TestScalarBytes(t *testing.T) {
	for _, tc := range []struct {
		name string
		rv   redimo.Value
		want string
	}{
		{name: "binary", rv: redimo.BytesValue{B: []byte("bin")}, want: "bin"},
		{name: "number", rv: redimo.IntValue{I: 42}, want: "42"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(scalarBytes(tc.rv)); got != tc.want {
				t.Fatalf("scalarBytes = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestIntegerBounds(t *testing.T) {
	for _, tc := range []struct {
		delta int64
		min   int64
		max   int64
	}{
		{delta: 0, min: math.MinInt64, max: math.MaxInt64},
		{delta: 1, min: math.MinInt64, max: math.MaxInt64 - 1},
		{delta: -1, min: math.MinInt64 + 1, max: math.MaxInt64},
		{delta: math.MaxInt64, min: math.MinInt64, max: 0},
		{delta: math.MinInt64, min: 0, max: math.MaxInt64},
	} {
		min, max := integerBounds(tc.delta)
		if min != tc.min || max != tc.max {
			t.Errorf("integerBounds(%d) = [%d,%d], want [%d,%d]", tc.delta, min, max, tc.min, tc.max)
		}
	}
}

type fakeUpdateItemClient struct {
	input *dynamodb.UpdateItemInput
	out   *dynamodb.UpdateItemOutput
	err   error
}

func (f *fakeUpdateItemClient) UpdateItem(_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	f.input = input
	return f.out, f.err
}

func TestNativeAddStringMissing(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{}}}
	native := newNativeCounters(client, "counters")
	got, applied, err := native.addString(context.Background(), "0:key", 7)
	if err != nil || !applied || got != 7 {
		t.Fatalf("addString = %d, %v, %v; want 7, true, nil", got, applied, err)
	}
	input := client.input
	if input.TableName == nil || *input.TableName != "counters" || *input.UpdateExpression != "ADD #val :delta" {
		t.Fatalf("unexpected UpdateItem: %+v", input)
	}
	if got := input.Key["sk"].(*types.AttributeValueMemberB).Value; len(got) != 1 || got[0] != 0 {
		t.Fatalf("String sk = %v, want [0]", got)
	}
	if input.ReturnValues != types.ReturnValueUpdatedOld {
		t.Fatalf("ReturnValues = %v, want UPDATED_OLD", input.ReturnValues)
	}
	values := input.ExpressionAttributeValues
	for name, want := range map[string]string{":delta": "7", ":minVal": strconv.FormatInt(math.MinInt64, 10), ":maxVal": strconv.FormatInt(math.MaxInt64-7, 10)} {
		if got := values[name].(*types.AttributeValueMemberN).Value; got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestNativeAddHashReturnsOldAndCreationState(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{
		"val": &types.AttributeValueMemberN{Value: "41"},
	}}}
	native := newNativeCounters(client, "counters")
	got, isNew, applied, err := native.addHash(context.Background(), "0:hash", "field", -1)
	if err != nil || !applied || isNew || got != 40 {
		t.Fatalf("addHash = %d, new=%v, applied=%v, err=%v; want 40, false, true, nil", got, isNew, applied, err)
	}
	sk := client.input.Key["sk"].(*types.AttributeValueMemberB).Value
	if len(sk) != 6 || sk[0] != 1 || string(sk[1:]) != "field" {
		t.Fatalf("Hash sk = %v, want 0x01||field", sk)
	}
}

func TestNativeAddConditionFailureFallsBack(t *testing.T) {
	client := &fakeUpdateItemClient{err: &types.ConditionalCheckFailedException{Message: new(string)}}
	native := newNativeCounters(client, "counters")
	got, applied, err := native.addString(context.Background(), "key", 1)
	if err != nil || applied || got != 0 {
		t.Fatalf("condition failure = %d, applied %v, err %v; want 0, false, nil", got, applied, err)
	}
	backendErr := errors.New("backend")
	client.err = backendErr
	got, applied, err = native.addString(context.Background(), "key", 1)
	if !errors.Is(err, backendErr) || applied || got != 0 {
		t.Fatalf("backend failure = %d, applied %v, err %v; want 0, false, backend error", got, applied, err)
	}
}

func TestNativeStoreFastPathSkipsCAS(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{}}}
	store := &redimoStore{counterMode: CounterModeNative, native: newNativeCounters(client, "counters")}

	got, err := store.IncrBy(context.Background(), "key", 3)
	if err != nil || got != 3 {
		t.Fatalf("IncrBy = %d, %v; want 3, nil", got, err)
	}
	got, isNew, err := store.HIncrBy(context.Background(), "hash", "field", -2)
	if err != nil || got != -2 || !isNew {
		t.Fatalf("HIncrBy = %d, new=%v, err=%v; want -2, true, nil", got, isNew, err)
	}
}

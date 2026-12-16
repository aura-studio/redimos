package storage

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	redimo "github.com/aura-studio/redimo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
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

type storedNumber string

func (n storedNumber) ToAV() types.AttributeValue {
	return &types.AttributeValueMemberN{Value: string(n)}
}

func TestScalarBytes(t *testing.T) {
	for _, tc := range []struct {
		name string
		rv   redimo.Value
		want string
	}{
		{name: "binary", rv: redimo.BytesValue{B: []byte("bin")}, want: "bin"},
		{name: "number", rv: redimo.IntValue{I: 42}, want: "42"},
		{name: "integer precision", rv: storedNumber("9223372036854775807"), want: "9223372036854775807"},
		{name: "scale", rv: storedNumber("4.00"), want: "4"},
		{name: "exponent", rv: storedNumber("1e3"), want: "1000"},
		{name: "seventeen places", rv: storedNumber("9e-18"), want: "0.00000000000000001"},
		{name: "round to zero", rv: storedNumber("1e-20"), want: "0"},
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
	input  *dynamodb.UpdateItemInput
	inputs []*dynamodb.UpdateItemInput
	out    *dynamodb.UpdateItemOutput
	err    error
}

func (f *fakeUpdateItemClient) UpdateItem(_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	f.input = input
	f.inputs = append(f.inputs, input)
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
	gotFloat, err := store.IncrByFloat(context.Background(), "float", 0.5)
	if err != nil || string(gotFloat) != "0.5" {
		t.Fatalf("IncrByFloat = %q, %v; want 0.5, nil", gotFloat, err)
	}
	gotFloat, isNew, err = store.HIncrByFloat(context.Background(), "hash-float", "field", 1.25)
	if err != nil || string(gotFloat) != "1.25" || !isNew {
		t.Fatalf("HIncrByFloat = %q, new=%v, err=%v; want 1.25, true, nil", gotFloat, isNew, err)
	}
}

func TestNativeAddFloatFormatsSumAndMarksValue(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{
		"val": &types.AttributeValueMemberN{Value: "1.25"},
	}}}
	native := newNativeCounters(client, "counters")
	got, isNew, applied, err := native.addHashFloat(context.Background(), "hash", "field", 2.75)
	if err != nil || !applied || isNew || string(got) != "4" {
		t.Fatalf("addHashFloat = %q, new=%v, applied=%v, err=%v; want 4, false, true, nil", got, isNew, applied, err)
	}
	input := client.input
	if *input.UpdateExpression != "SET #nf = :marker ADD #val :delta" || input.ReturnValues != types.ReturnValueUpdatedOld {
		t.Fatalf("unexpected float ADD: %+v", input)
	}
	if marker, ok := input.ExpressionAttributeValues[":marker"].(*types.AttributeValueMemberB); !ok || len(marker.Value) != 16 {
		t.Fatalf("float marker = %T, want 16-byte Binary", input.ExpressionAttributeValues[":marker"])
	}
	if condition := *input.ConditionExpression; strings.Contains(condition, "#nf") {
		t.Fatalf("float ADD unexpectedly excludes marked values: %s", condition)
	}
}

func TestNativeFloatNormalizesPrecisionChangingResult(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{}}}
	native := newNativeCounters(client, "counters")
	got, applied, err := native.addStringFloat(context.Background(), "tiny", 1e-20)
	if err != nil || !applied || string(got) != "0" {
		t.Fatalf("addStringFloat = %q, applied=%v, err=%v; want 0, true, nil", got, applied, err)
	}
	input := client.input
	if *input.UpdateExpression != "SET #val = :newVal" || *input.ConditionExpression != "#val = :sum AND #nf = :marker" {
		t.Fatalf("normalization update = %+v", input)
	}
	values := input.ExpressionAttributeValues
	if values[":sum"].(*types.AttributeValueMemberN).Value != "0.00000000000000000001" || values[":newVal"].(*types.AttributeValueMemberN).Value != "0" {
		t.Fatalf("normalization values = %+v", values)
	}
	if len(client.inputs) != 2 || values[":marker"] != client.inputs[0].ExpressionAttributeValues[":marker"] {
		t.Fatal("normalization did not reuse the ADD generation marker")
	}
}

func TestNativeNumberWritesUseDistinctGenerationMarkers(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{}}
	native := newNativeCounters(client, "counters")
	old := &types.AttributeValueMemberN{Value: "1.25"}
	for i := 0; i < 2; i++ {
		ok, err := native.setStringNumber(context.Background(), "key", []byte("4"), old, true)
		if err != nil || !ok {
			t.Fatalf("setStringNumber %d ok=%v err=%v", i, ok, err)
		}
	}
	first := client.inputs[0].ExpressionAttributeValues[":marker"].(*types.AttributeValueMemberB).Value
	second := client.inputs[1].ExpressionAttributeValues[":marker"].(*types.AttributeValueMemberB).Value
	if len(first) != 16 || len(second) != 16 || string(first) == string(second) {
		t.Fatalf("generation markers were not distinct 16-byte values: %x, %x", first, second)
	}
}

func TestNativeIntegerFallbackRemovesFloatMarker(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*nativeCounters) (bool, error)
	}{
		{name: "String", set: func(n *nativeCounters) (bool, error) {
			return n.setStringInteger(context.Background(), "key", 4, &types.AttributeValueMemberN{Value: "3"}, true)
		}},
		{name: "Hash", set: func(n *nativeCounters) (bool, error) {
			return n.setHashInteger(context.Background(), "hash", "field", 4, &types.AttributeValueMemberN{Value: "3"}, true)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{}}
			ok, err := tc.set(newNativeCounters(client, "counters"))
			if err != nil || !ok {
				t.Fatalf("integer fallback ok=%v err=%v", ok, err)
			}
			input := client.input
			if *input.UpdateExpression != "SET #val = :newVal REMOVE #nf" || *input.ConditionExpression != "#val = :old" {
				t.Fatalf("integer fallback update = %+v", input)
			}
			if got := input.ExpressionAttributeValues[":newVal"].(*types.AttributeValueMemberN).Value; got != "4" {
				t.Fatalf("integer Number = %q, want 4", got)
			}
		})
	}
}

type abaUpdateItemClient struct {
	value          string
	marker         []byte
	addApplied     chan struct{}
	allowNormalize chan struct{}
}

func (c *abaUpdateItemClient) UpdateItem(_ context.Context, input *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	values := input.ExpressionAttributeValues
	switch *input.UpdateExpression {
	case "SET #nf = :marker ADD #val :delta":
		old, _ := strconv.ParseInt(c.value, 10, 64)
		delta, _ := strconv.ParseInt(values[":delta"].(*types.AttributeValueMemberN).Value, 10, 64)
		c.value = strconv.FormatInt(old+delta, 10)
		c.marker = append([]byte(nil), values[":marker"].(*types.AttributeValueMemberB).Value...)
		close(c.addApplied)
		<-c.allowNormalize
		return &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{
			"val": &types.AttributeValueMemberN{Value: strconv.FormatInt(old, 10)},
		}}, nil
	case "SET #val = :newVal REMOVE #nf":
		if c.value != values[":old"].(*types.AttributeValueMemberN).Value {
			return nil, &types.ConditionalCheckFailedException{Message: new(string)}
		}
		c.value = values[":newVal"].(*types.AttributeValueMemberN).Value
		c.marker = nil
		return &dynamodb.UpdateItemOutput{}, nil
	case "SET #val = :newVal":
		marker := values[":marker"].(*types.AttributeValueMemberB).Value
		if c.value != values[":sum"].(*types.AttributeValueMemberN).Value || string(c.marker) != string(marker) {
			return nil, &types.ConditionalCheckFailedException{Message: new(string)}
		}
		c.value = values[":newVal"].(*types.AttributeValueMemberN).Value
		return &dynamodb.UpdateItemOutput{}, nil
	case "SET #val = :newVal, #nf = :marker":
		if c.value != values[":old"].(*types.AttributeValueMemberN).Value {
			return nil, &types.ConditionalCheckFailedException{Message: new(string)}
		}
		c.value = values[":newVal"].(*types.AttributeValueMemberN).Value
		c.marker = append([]byte(nil), values[":marker"].(*types.AttributeValueMemberB).Value...)
		return &dynamodb.UpdateItemOutput{}, nil
	default:
		return nil, errors.New("unexpected update expression: " + *input.UpdateExpression)
	}
}

func TestNativeFloatNormalizationCannotOverwriteLaterWrites(t *testing.T) {
	for _, target := range []string{"String", "Hash"} {
		for _, laterWrites := range []string{"integer", "float"} {
			t.Run(target+"/"+laterWrites, func(t *testing.T) {
				client := &abaUpdateItemClient{
					value:          "9007199254740992",
					addApplied:     make(chan struct{}),
					allowNormalize: make(chan struct{}),
				}
				native := newNativeCounters(client, "counters")
				type result struct {
					value   []byte
					isNew   bool
					applied bool
					err     error
				}
				resultCh := make(chan result, 1)
				go func() {
					if target == "String" {
						value, applied, err := native.addStringFloat(context.Background(), "key", 1)
						resultCh <- result{value: value, applied: applied, err: err}
						return
					}
					value, isNew, applied, err := native.addHashFloat(context.Background(), "hash", "field", 1)
					resultCh <- result{value: value, isNew: isNew, applied: applied, err: err}
				}()

				<-client.addApplied
				addMarker := string(client.marker)
				for _, next := range []int64{9007199254740994, 9007199254740993} {
					old := &types.AttributeValueMemberN{Value: client.value}
					var ok bool
					var err error
					if laterWrites == "integer" && target == "String" {
						ok, err = native.setStringInteger(context.Background(), "key", next, old, true)
					} else if laterWrites == "integer" {
						ok, err = native.setHashInteger(context.Background(), "hash", "field", next, old, true)
					} else if target == "String" {
						ok, err = native.setStringNumber(context.Background(), "key", []byte(strconv.FormatInt(next, 10)), old, true)
					} else {
						ok, err = native.setHashNumber(context.Background(), "hash", "field", []byte(strconv.FormatInt(next, 10)), old, true)
					}
					if err != nil || !ok {
						t.Fatalf("interleaved %s write to %d: ok=%v err=%v", laterWrites, next, ok, err)
					}
				}
				close(client.allowNormalize)
				got := <-resultCh
				if got.err != nil || !got.applied || got.isNew || string(got.value) != "9007199254740992" {
					t.Fatalf("float ADD = %q, new=%v, applied=%v, err=%v", got.value, got.isNew, got.applied, got.err)
				}
				if client.value != "9007199254740993" {
					t.Fatalf("stale normalization changed value to %q", client.value)
				}
				if laterWrites == "integer" && client.marker != nil {
					t.Fatalf("integer writes left marker %x", client.marker)
				}
				if laterWrites == "float" && (len(client.marker) != 16 || string(client.marker) == addMarker) {
					t.Fatalf("float writes did not replace generation: old=%x new=%x", addMarker, client.marker)
				}
			})
		}
	}
}

func TestNativeIntegerAddRejectsFloatMarkedValues(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{}}}
	native := newNativeCounters(client, "counters")
	if _, _, err := native.addString(context.Background(), "key", 1); err != nil {
		t.Fatal(err)
	}
	condition := *client.input.ConditionExpression
	if !strings.Contains(condition, "attribute_not_exists(#nf)") || client.input.ExpressionAttributeNames["#nf"] != "nf" {
		t.Fatalf("integer condition does not exclude floats: %s", condition)
	}
}

func TestFormatNativeFloatSum(t *testing.T) {
	for _, tc := range []struct {
		old, delta, want, exact string
	}{
		{old: "1.25", delta: "2.75", want: "4"},
		{old: "0.1", delta: "0.2", want: "0.3"},
		{old: "0", delta: "1e-20", want: "0", exact: "0.00000000000000000001"},
		{old: "9223372036854775808", delta: "1", want: "9223372036854776000", exact: "9223372036854775809"},
	} {
		got, exact, err := formatNativeFloatSum(tc.old, tc.delta)
		if err != nil || string(got) != tc.want || exact != tc.exact {
			t.Errorf("formatNativeFloatSum(%q, %q) = %q, %q, %v; want %q, %q", tc.old, tc.delta, got, exact, err, tc.want, tc.exact)
		}
	}
}

func TestNativeFloatFallbacks(t *testing.T) {
	client := &fakeUpdateItemClient{err: &smithy.GenericAPIError{Code: "ValidationException"}}
	native := newNativeCounters(client, "counters")
	got, applied, err := native.addStringFloat(context.Background(), "key", 1e-20)
	if err != nil || applied || got != nil {
		t.Fatalf("validation fallback = %q, applied=%v, err=%v", got, applied, err)
	}
	client.err = nil
	client.out = &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{}}
	got, applied, err = native.addStringFloat(context.Background(), "key", 0)
	if err != nil || applied || got != nil {
		t.Fatalf("zero fallback = %q, applied=%v, err=%v", got, applied, err)
	}
}

func TestNativeSetFloatUsesOriginalAttributeValue(t *testing.T) {
	client := &fakeUpdateItemClient{out: &dynamodb.UpdateItemOutput{}}
	native := newNativeCounters(client, "counters")
	old := &types.AttributeValueMemberB{Value: []byte("1.25")}
	ok, err := native.setStringNumber(context.Background(), "key", []byte("4"), old, true)
	if err != nil || !ok {
		t.Fatalf("setStringNumber ok=%v err=%v", ok, err)
	}
	input := client.input
	if *input.ConditionExpression != "#val = :old" || input.ExpressionAttributeValues[":old"] != old {
		t.Fatalf("setStringNumber condition = %+v", input)
	}
	if got := input.ExpressionAttributeValues[":newVal"].(*types.AttributeValueMemberN).Value; got != "4" {
		t.Fatalf("new Number = %q, want 4", got)
	}
}

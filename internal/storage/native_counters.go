package storage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
)

type updateItemClient interface {
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

type nativeCounters struct {
	client updateItemClient
	table  string
}

func newNativeCounters(client updateItemClient, table string) *nativeCounters {
	return &nativeCounters{client: client, table: table}
}

func newNumberMarker() (*types.AttributeValueMemberB, error) {
	marker := make([]byte, 16)
	if _, err := rand.Read(marker); err != nil {
		return nil, err
	}
	return &types.AttributeValueMemberB{Value: marker}, nil
}

func integerBounds(delta int64) (int64, int64) {
	if delta >= 0 {
		return math.MinInt64, math.MaxInt64 - delta
	}
	return math.MinInt64 - delta, math.MaxInt64
}

func nativeKey(pk string, sk []byte) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": &types.AttributeValueMemberB{Value: []byte(pk)},
		"sk": &types.AttributeValueMemberB{Value: sk},
	}
}

func (n *nativeCounters) addString(ctx context.Context, pk string, delta int64) (newVal int64, applied bool, err error) {
	old, _, applied, err := n.add(ctx, nativeKey(pk, []byte{0}), delta)
	if err != nil || !applied {
		return 0, applied, err
	}
	return old + delta, true, nil
}

func (n *nativeCounters) addHash(ctx context.Context, pk, field string, delta int64) (newVal int64, isNew, applied bool, err error) {
	sk := make([]byte, 1, len(field)+1)
	sk[0] = 1
	sk = append(sk, field...)
	old, existed, applied, err := n.add(ctx, nativeKey(pk, sk), delta)
	if err != nil || !applied {
		return 0, false, applied, err
	}
	return old + delta, !existed, true, nil
}

// The condition constrains type and result range, not equality with a previously
// read value, so concurrent native updates do not turn into old-value CAS conflicts.
func (n *nativeCounters) add(ctx context.Context, key map[string]types.AttributeValue, delta int64) (oldVal int64, existed, applied bool, err error) {
	minVal, maxVal := integerBounds(delta)
	out, err := n.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(n.table),
		Key:                 key,
		UpdateExpression:    aws.String("ADD #val :delta"),
		ConditionExpression: aws.String("attribute_not_exists(#val) OR (attribute_type(#val, :number) AND attribute_not_exists(#nf) AND #val BETWEEN :minVal AND :maxVal)"),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
			"#nf":  "nf",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":delta":  &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":number": &types.AttributeValueMemberS{Value: "N"},
			":minVal": &types.AttributeValueMemberN{Value: strconv.FormatInt(minVal, 10)},
			":maxVal": &types.AttributeValueMemberN{Value: strconv.FormatInt(maxVal, 10)},
		},
		ReturnValues: types.ReturnValueUpdatedOld,
	})
	if err != nil {
		var conditionFailed *types.ConditionalCheckFailedException
		if errors.As(err, &conditionFailed) {
			return 0, false, false, nil
		}
		return 0, false, false, err
	}

	old, ok := out.Attributes["val"]
	if !ok {
		return 0, false, true, nil
	}
	oldVal, err = parseStoredInt([]byte(old.(*types.AttributeValueMemberN).Value))
	if err != nil {
		return 0, true, true, err
	}
	return oldVal, true, true, nil
}

func (n *nativeCounters) addStringFloat(ctx context.Context, pk string, delta float64) (newVal []byte, applied bool, err error) {
	newVal, _, applied, err = n.addFloat(ctx, nativeKey(pk, []byte{0}), delta)
	return newVal, applied, err
}

func (n *nativeCounters) addHashFloat(ctx context.Context, pk, field string, delta float64) (newVal []byte, isNew, applied bool, err error) {
	sk := make([]byte, 1, len(field)+1)
	sk[0] = 1
	sk = append(sk, field...)
	newVal, existed, applied, err := n.addFloat(ctx, nativeKey(pk, sk), delta)
	return newVal, !existed && applied, applied, err
}

func (n *nativeCounters) addFloat(ctx context.Context, key map[string]types.AttributeValue, delta float64) (newVal []byte, existed, applied bool, err error) {
	if delta == 0 || math.IsNaN(delta) || math.IsInf(delta, 0) {
		return nil, false, false, nil
	}
	deltaText := strconv.FormatFloat(delta, 'g', -1, 64)
	marker, err := newNumberMarker()
	if err != nil {
		return nil, false, false, err
	}
	out, err := n.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(n.table),
		Key:                 key,
		UpdateExpression:    aws.String("SET #nf = :marker ADD #val :delta"),
		ConditionExpression: aws.String("attribute_not_exists(#val) OR attribute_type(#val, :number)"),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
			"#nf":  "nf",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":delta":  &types.AttributeValueMemberN{Value: deltaText},
			":number": &types.AttributeValueMemberS{Value: "N"},
			":marker": marker,
		},
		ReturnValues: types.ReturnValueUpdatedOld,
	})
	if err != nil {
		var conditionFailed *types.ConditionalCheckFailedException
		if errors.As(err, &conditionFailed) || isValidationException(err) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}

	oldText := "0"
	old, existed := out.Attributes["val"]
	if existed {
		number, ok := old.(*types.AttributeValueMemberN)
		if !ok {
			return nil, true, true, fmt.Errorf("native float old value has type %T", old)
		}
		oldText = number.Value
	}
	newVal, exactSum, err := formatNativeFloatSum(oldText, deltaText)
	if err == nil && exactSum != "" {
		_ = n.normalizeFloat(ctx, key, exactSum, newVal, marker)
	}
	return newVal, existed, true, err
}

func formatNativeFloatSum(oldText, deltaText string) (newVal []byte, exactSum string, err error) {
	old, ok := new(big.Rat).SetString(oldText)
	if !ok {
		return nil, "", fmt.Errorf("invalid native old Number %q", oldText)
	}
	delta, ok := new(big.Rat).SetString(deltaText)
	if !ok {
		return nil, "", fmt.Errorf("invalid native delta Number %q", deltaText)
	}
	sum := new(big.Rat).Add(old, delta)
	f, _ := sum.Float64()
	newVal = formatRedisFloat(f)
	formatted, ok := new(big.Rat).SetString(string(newVal))
	if ok && formatted.Cmp(sum) == 0 {
		return newVal, "", nil
	}
	exactSum, err = decimalRat(sum)
	return newVal, exactSum, err
}

func decimalRat(value *big.Rat) (string, error) {
	denominator := new(big.Int).Set(value.Denom())
	one := big.NewInt(1)
	if denominator.Cmp(one) == 0 {
		return value.FloatString(0), nil
	}
	twos, fives := 0, 0
	for denominator.Bit(0) == 0 {
		denominator.Rsh(denominator, 1)
		twos++
	}
	five := big.NewInt(5)
	remainder := new(big.Int)
	for denominator.Cmp(one) != 0 {
		quotient := new(big.Int)
		quotient.DivMod(denominator, five, remainder)
		if remainder.Sign() != 0 {
			return "", fmt.Errorf("native sum is not a finite decimal")
		}
		denominator = quotient
		fives++
	}
	if twos > fives {
		return value.FloatString(twos), nil
	}
	return value.FloatString(fives), nil
}

func (n *nativeCounters) normalizeFloat(ctx context.Context, key map[string]types.AttributeValue, exactSum string, newVal []byte, marker types.AttributeValue) error {
	_, err := n.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(n.table),
		Key:                 key,
		UpdateExpression:    aws.String("SET #val = :newVal"),
		ConditionExpression: aws.String("#val = :sum AND #nf = :marker"),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
			"#nf":  "nf",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":sum":    &types.AttributeValueMemberN{Value: exactSum},
			":newVal": &types.AttributeValueMemberN{Value: string(newVal)},
			":marker": marker,
		},
	})
	return err
}

func (n *nativeCounters) setStringInteger(ctx context.Context, pk string, newVal int64, old types.AttributeValue, oldExists bool) (bool, error) {
	return n.setInteger(ctx, nativeKey(pk, []byte{0}), newVal, old, oldExists)
}

func (n *nativeCounters) setHashInteger(ctx context.Context, pk, field string, newVal int64, old types.AttributeValue, oldExists bool) (bool, error) {
	sk := make([]byte, 1, len(field)+1)
	sk[0] = 1
	sk = append(sk, field...)
	return n.setInteger(ctx, nativeKey(pk, sk), newVal, old, oldExists)
}

func (n *nativeCounters) setInteger(ctx context.Context, key map[string]types.AttributeValue, newVal int64, old types.AttributeValue, oldExists bool) (bool, error) {
	condition := "attribute_not_exists(#val)"
	values := map[string]types.AttributeValue{
		":newVal": &types.AttributeValueMemberN{Value: strconv.FormatInt(newVal, 10)},
	}
	if oldExists {
		condition = "#val = :old"
		values[":old"] = old
	}
	_, err := n.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(n.table),
		Key:                 key,
		UpdateExpression:    aws.String("SET #val = :newVal REMOVE #nf"),
		ConditionExpression: aws.String(condition),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
			"#nf":  "nf",
		},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var conditionFailed *types.ConditionalCheckFailedException
		if errors.As(err, &conditionFailed) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (n *nativeCounters) setStringNumber(ctx context.Context, pk string, newVal []byte, old types.AttributeValue, oldExists bool) (bool, error) {
	return n.setNumber(ctx, nativeKey(pk, []byte{0}), newVal, old, oldExists)
}

func (n *nativeCounters) setHashNumber(ctx context.Context, pk, field string, newVal []byte, old types.AttributeValue, oldExists bool) (bool, error) {
	sk := make([]byte, 1, len(field)+1)
	sk[0] = 1
	sk = append(sk, field...)
	return n.setNumber(ctx, nativeKey(pk, sk), newVal, old, oldExists)
}

func (n *nativeCounters) setNumber(ctx context.Context, key map[string]types.AttributeValue, newVal []byte, old types.AttributeValue, oldExists bool) (bool, error) {
	marker, err := newNumberMarker()
	if err != nil {
		return false, err
	}
	condition := "attribute_not_exists(#val)"
	values := map[string]types.AttributeValue{
		":newVal": &types.AttributeValueMemberN{Value: string(newVal)},
		":marker": marker,
	}
	if oldExists {
		condition = "#val = :old"
		values[":old"] = old
	}
	_, err = n.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:           aws.String(n.table),
		Key:                 key,
		UpdateExpression:    aws.String("SET #val = :newVal, #nf = :marker"),
		ConditionExpression: aws.String(condition),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
			"#nf":  "nf",
		},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var conditionFailed *types.ConditionalCheckFailedException
		if errors.As(err, &conditionFailed) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func isValidationException(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "ValidationException"
}

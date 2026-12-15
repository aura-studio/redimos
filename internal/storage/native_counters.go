package storage

import (
	"context"
	"errors"
	"math"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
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
		ConditionExpression: aws.String("attribute_not_exists(#val) OR (attribute_type(#val, :number) AND #val BETWEEN :minVal AND :maxVal)"),
		ExpressionAttributeNames: map[string]string{
			"#val": "val",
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

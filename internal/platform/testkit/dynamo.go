package testkit

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Dynamo is an in-memory DynamoDB with the calls the services make: PutItem (optionally
// with attribute_not_exists(pk)), GetItem, UpdateItem (SET #a = :to IF #a = :from) and
// CreateTable. Every table is keyed by "pk". Set Fail to make every call fail.
type Dynamo struct {
	mu     sync.Mutex
	tables map[string]map[string]map[string]types.AttributeValue
	Fail   error
}

// NewDynamo returns an empty store.
func NewDynamo() *Dynamo {
	return &Dynamo{tables: map[string]map[string]map[string]types.AttributeValue{}}
}

func (d *Dynamo) table(name string) map[string]map[string]types.AttributeValue {
	t, ok := d.tables[name]
	if !ok {
		t = map[string]map[string]types.AttributeValue{}
		d.tables[name] = t
	}
	return t
}

func pkOf(m map[string]types.AttributeValue) string {
	if s, ok := m["pk"].(*types.AttributeValueMemberS); ok {
		return s.Value
	}
	return ""
}

// PutItem stores the item.
func (d *Dynamo) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail != nil {
		return nil, d.Fail
	}
	t := d.table(aws.ToString(in.TableName))
	pk := pkOf(in.Item)
	if strings.Contains(aws.ToString(in.ConditionExpression), "attribute_not_exists") {
		if _, ok := t[pk]; ok {
			return nil, &types.ConditionalCheckFailedException{Message: aws.String("exists")}
		}
	}
	cp := make(map[string]types.AttributeValue, len(in.Item))
	for k, v := range in.Item {
		cp[k] = v
	}
	t[pk] = cp
	return &dynamodb.PutItemOutput{}, nil
}

// GetItem returns the item, or no item.
func (d *Dynamo) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail != nil {
		return nil, d.Fail
	}
	return &dynamodb.GetItemOutput{Item: d.table(aws.ToString(in.TableName))[pkOf(in.Key)]}, nil
}

// UpdateItem supports "SET #a = :to" with the condition "#a = :from".
func (d *Dynamo) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail != nil {
		return nil, d.Fail
	}
	item, ok := d.table(aws.ToString(in.TableName))[pkOf(in.Key)]
	attr := in.ExpressionAttributeNames["#a"]
	if !ok || attr == "" {
		return nil, &types.ConditionalCheckFailedException{Message: aws.String("missing")}
	}
	from, _ := in.ExpressionAttributeValues[":from"].(*types.AttributeValueMemberS)
	cur, _ := item[attr].(*types.AttributeValueMemberS)
	if from != nil && (cur == nil || cur.Value != from.Value) {
		return nil, &types.ConditionalCheckFailedException{Message: aws.String("changed")}
	}
	item[attr] = in.ExpressionAttributeValues[":to"]
	return &dynamodb.UpdateItemOutput{}, nil
}

// CreateTable creates the table, or fails with ResourceInUseException if it exists.
func (d *Dynamo) CreateTable(_ context.Context, in *dynamodb.CreateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail != nil {
		return nil, d.Fail
	}
	if _, ok := d.tables[aws.ToString(in.TableName)]; ok {
		return nil, &types.ResourceInUseException{Message: aws.String("exists")}
	}
	d.table(aws.ToString(in.TableName))
	return &dynamodb.CreateTableOutput{}, nil
}

// Len counts the items in a table.
func (d *Dynamo) Len(table string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.tables[table])
}

// ErrDown is a ready-made failure for Fail.
var ErrDown = errors.New("dynamodb down")

// Keys lists the pk values in a table.
func (d *Dynamo) Keys(table string) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, 0, len(d.tables[table]))
	for k := range d.tables[table] {
		out = append(out, k)
	}
	return out
}

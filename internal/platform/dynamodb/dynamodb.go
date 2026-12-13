// Package dynamodb connects to DynamoDB (DynamoDB Local in the reference
// implementation) and offers string-map get/put helpers.
package dynamodb

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"ticketing/internal/platform/retry"
	"ticketing/internal/platform/telemetry"
)

// API is the part of the DynamoDB client the services use.
type API interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	CreateTable(ctx context.Context, in *dynamodb.CreateTableInput, opts ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
}

// Store wraps a client with string-map helpers. Every table has a string key "pk".
type Store struct{ API API }

// Connect returns a store once every table exists (created if missing).
func Connect(ctx context.Context, endpoint string, tables ...string) *Store {
	cfg, _ := config.LoadDefaultConfig(ctx, config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("local", "local", "")))
	c := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoint) })
	s := &Store{API: c}
	_ = retry.Until(ctx, "dynamodb", func() error { return s.EnsureTables(ctx, tables...) })
	return s
}

// EnsureTables creates the tables that do not exist yet.
func (s *Store) EnsureTables(ctx context.Context, tables ...string) error {
	for _, t := range tables {
		_, err := s.API.CreateTable(ctx, &dynamodb.CreateTableInput{
			TableName:            aws.String(t),
			AttributeDefinitions: []types.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS}},
			KeySchema:            []types.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash}},
			BillingMode:          types.BillingModePayPerRequest,
		})
		var inUse *types.ResourceInUseException
		if err != nil && !errors.As(err, &inUse) {
			return err
		}
	}
	return nil
}

// Put writes item (all string attributes) to table.
func (s *Store) Put(ctx context.Context, table string, item map[string]string) error {
	start := time.Now()
	_, err := s.API.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: toAV(item)})
	telemetry.Observe("dynamodb", "put_"+table, start, err)
	return err
}

// PutNew writes item only if no item with its pk exists. It reports false if one did.
func (s *Store) PutNew(ctx context.Context, table string, item map[string]string) (bool, error) {
	start := time.Now()
	_, err := s.API.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: toAV(item),
		ConditionExpression: aws.String("attribute_not_exists(pk)")})
	telemetry.Observe("dynamodb", "put_new_"+table, start, err)
	var cond *types.ConditionalCheckFailedException
	if errors.As(err, &cond) {
		return false, nil
	}
	return err == nil, err
}

// Get reads the item with key pk; nil if absent.
func (s *Store) Get(ctx context.Context, table, pk string) (map[string]string, error) {
	start := time.Now()
	out, err := s.API.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(table),
		Key: map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}}})
	telemetry.Observe("dynamodb", "get_"+table, start, err)
	if err != nil || out.Item == nil {
		return nil, err
	}
	m := make(map[string]string, len(out.Item))
	for k, v := range out.Item {
		if sv, ok := v.(*types.AttributeValueMemberS); ok {
			m[k] = sv.Value
		}
	}
	return m, nil
}

// SetIf sets attr=to on item pk only if attr currently equals from. It reports
// false if the condition failed (someone else changed it first).
func (s *Store) SetIf(ctx context.Context, table, pk, attr, from, to string) (bool, error) {
	start := time.Now()
	_, err := s.API.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(table),
		Key:                       map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}},
		UpdateExpression:          aws.String("SET #a = :to"),
		ConditionExpression:       aws.String("#a = :from"),
		ExpressionAttributeNames:  map[string]string{"#a": attr},
		ExpressionAttributeValues: map[string]types.AttributeValue{":to": &types.AttributeValueMemberS{Value: to}, ":from": &types.AttributeValueMemberS{Value: from}},
	})
	telemetry.Observe("dynamodb", "update_"+table, start, err)
	var cond *types.ConditionalCheckFailedException
	if errors.As(err, &cond) {
		return false, nil
	}
	return err == nil, err
}

func toAV(item map[string]string) map[string]types.AttributeValue {
	av := make(map[string]types.AttributeValue, len(item))
	for k, v := range item {
		av[k] = &types.AttributeValueMemberS{Value: v}
	}
	return av
}

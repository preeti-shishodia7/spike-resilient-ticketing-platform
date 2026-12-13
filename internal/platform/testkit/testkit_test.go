package testkit

import (
	"context"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { os.Exit(RunWithPostgres(m)) }

func TestPostgres(t *testing.T) {
	c, err := pgx.Connect(context.Background(), PostgresURL())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	var n int
	if err := c.QueryRow(context.Background(), "select 1").Scan(&n); err != nil || n != 1 {
		t.Fatalf("select 1 = %d, %v", n, err)
	}
}

func TestRedisAndKafka(t *testing.T) {
	_, rdb := Redis(t)
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(Kafka(t)), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(context.Background(), &kgo.Record{Topic: "t", Value: []byte("x")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

func TestDynamo(t *testing.T) {
	ctx := context.Background()
	d := NewDynamo()
	tbl := aws.String("t")
	if _, err := d.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: tbl}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: tbl}); err == nil {
		t.Fatal("second create must fail")
	}
	item := map[string]types.AttributeValue{"pk": s("a"), "v": s("1")}
	if _, err := d.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item, ConditionExpression: aws.String("attribute_not_exists(pk)")}); err == nil {
		t.Fatal("conditional put on existing item must fail")
	}
	upd := func(from string) error {
		_, err := d.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl, Key: map[string]types.AttributeValue{"pk": s("a")},
			ExpressionAttributeNames: map[string]string{"#a": "v"}, ExpressionAttributeValues: map[string]types.AttributeValue{":from": s(from), ":to": s("2")}})
		return err
	}
	if err := upd("9"); err == nil {
		t.Fatal("update with wrong from must fail")
	}
	if err := upd("1"); err != nil {
		t.Fatal(err)
	}
	out, _ := d.GetItem(ctx, &dynamodb.GetItemInput{TableName: tbl, Key: map[string]types.AttributeValue{"pk": s("a")}})
	if out.Item["v"].(*types.AttributeValueMemberS).Value != "2" || d.Len("t") != 1 || len(d.Keys("t")) != 1 {
		t.Fatalf("got %v", out.Item)
	}
	if _, err := d.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl, Key: map[string]types.AttributeValue{"pk": s("zz")}}); err == nil {
		t.Fatal("update of a missing item must fail")
	}
	d.Fail = ErrDown
	for _, err := range []error{
		func() error { _, e := d.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item}); return e }(),
		func() error { _, e := d.GetItem(ctx, &dynamodb.GetItemInput{TableName: tbl}); return e }(),
		func() error { _, e := d.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl}); return e }(),
		func() error { _, e := d.CreateTable(ctx, &dynamodb.CreateTableInput{TableName: tbl}); return e }(),
	} {
		if err == nil {
			t.Fatal("Fail must fail every call")
		}
	}
}

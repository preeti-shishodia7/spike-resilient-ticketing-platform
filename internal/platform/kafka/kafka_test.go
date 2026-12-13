package kafka

import (
	"context"
	"strconv"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/platform/testkit"
)

func TestNewClientCreatesTopics(t *testing.T) {
	ctx := context.Background()
	cl, err := NewClient(ctx, testkit.Kafka(t), map[string]int32{"a": 3, "b": 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	r, err := cl.ProduceSync(ctx, &kgo.Record{Topic: "a", Key: []byte("k"), Value: []byte("v"),
		Headers: []kgo.RecordHeader{{Key: "trace_id", Value: []byte("t1")}}}).First()
	if err != nil {
		t.Fatal(err)
	}
	if got := Where(r, "a"); got != "a p"+itoa(r.Partition)+" @0" {
		t.Errorf("Where = %q", got)
	}
	if Where(nil, "a") != "a" || Header(r, "trace_id") != "t1" || Header(r, "missing") != "" {
		t.Error("Where(nil)/Header mismatch")
	}
	// Second call: the topics exist already, which is not an error.
	cl2, err := NewClient(ctx, testkit.Kafka(t), map[string]int32{"a": 3})
	if err != nil {
		t.Fatal(err)
	}
	cl2.Close()
}

func TestNewClientBadOption(t *testing.T) {
	if _, err := NewClient(context.Background(), "localhost:9092", nil, kgo.MaxBufferedRecords(0)); err == nil {
		t.Fatal("an invalid option must fail")
	}
}

func itoa(p int32) string { return strconv.Itoa(int(p)) }

// Package kafka creates franz-go clients and the topics they need.
package kafka

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"ticketing/internal/platform/retry"
)

// NewClient returns a client once every topic in topics (name → partitions) exists.
func NewClient(ctx context.Context, brokers string, topics map[string]int32, opts ...kgo.Opt) (*kgo.Client, error) {
	base := []kgo.Opt{kgo.SeedBrokers(brokers), kgo.ProducerLinger(2 * time.Millisecond)}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, err
	}
	adm := kadm.NewClient(cl)
	err = retry.Until(ctx, "kafka", func() error {
		for topic, n := range topics {
			res, err := adm.CreateTopics(ctx, n, 1, nil, topic)
			if err != nil {
				return err
			}
			for _, r := range res {
				if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
					return r.Err
				}
			}
		}
		return nil
	})
	return cl, err
}

// Header returns the value of record header k, or "".
func Header(rec *kgo.Record, k string) string {
	for _, h := range rec.Headers {
		if h.Key == k {
			return string(h.Value)
		}
	}
	return ""
}

// Where names a record's position: "topic pN @offset" (or topic alone if rec is nil).
func Where(rec *kgo.Record, topic string) string {
	if rec == nil {
		return topic
	}
	return rec.Topic + " p" + strconv.Itoa(int(rec.Partition)) + " @" + strconv.FormatInt(rec.Offset, 10)
}

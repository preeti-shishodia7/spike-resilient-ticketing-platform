package orders

import (
	"context"
	"slices"
	"strings"
	"time"

	"ticketing/internal/platform/dynamodb"
)

// StatusTable is the order-status read model for polling.
const StatusTable = "order_status"

// ReadModel is the order-status view in DynamoDB. Best effort: losing a write delays
// the customer's screen, never the order.
type ReadModel struct{ ddb *dynamodb.Store }

// NewReadModel returns the read model.
func NewReadModel(ddb *dynamodb.Store) *ReadModel { return &ReadModel{ddb: ddb} }

// Put writes the order's view; pk and updated_at are set here.
func (m *ReadModel) Put(ctx context.Context, orderID string, fields map[string]string) error {
	item := map[string]string{"pk": orderID, "updated_at": time.Now().UTC().Format(time.RFC3339Nano)}
	for k, v := range fields {
		if v != "" {
			item[k] = v
		}
	}
	return m.ddb.Put(ctx, StatusTable, item)
}

// Get returns the order's view, nil if unknown.
func (m *ReadModel) Get(ctx context.Context, orderID string) (map[string]string, error) {
	v, err := m.ddb.Get(ctx, StatusTable, orderID)
	if v != nil {
		v["order_id"] = v["pk"]
		delete(v, "pk")
	}
	return v, err
}

// userKey is the per-user list of order ids, in the same table.
func userKey(user string) string { return "user#" + user }

// AddToUser appends orderID to the user's order list (a few orders per user: the
// purchase limit). Optimistic: a conditional write, retried on a concurrent change.
func (m *ReadModel) AddToUser(ctx context.Context, user, orderID string) error {
	for range 3 {
		cur, err := m.ddb.Get(ctx, StatusTable, userKey(user))
		if err != nil {
			return err
		}
		if cur == nil {
			if ok, err := m.ddb.PutNew(ctx, StatusTable, map[string]string{"pk": userKey(user), "orders": orderID}); err != nil || ok {
				return err
			}
			continue
		}
		list := strings.Split(cur["orders"], ",")
		if slices.Contains(list, orderID) {
			return nil
		}
		if ok, err := m.ddb.SetIf(ctx, StatusTable, userKey(user), "orders", cur["orders"], cur["orders"]+","+orderID); err != nil || ok {
			return err
		}
	}
	return nil
}

// OfUser returns the user's order ids, newest last.
func (m *ReadModel) OfUser(ctx context.Context, user string) ([]string, error) {
	cur, err := m.ddb.Get(ctx, StatusTable, userKey(user))
	if err != nil || cur == nil || cur["orders"] == "" {
		return nil, err
	}
	return strings.Split(cur["orders"], ","), nil
}

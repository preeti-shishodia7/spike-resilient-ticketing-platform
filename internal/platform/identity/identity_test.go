package identity

import (
	"context"
	"testing"
)

func TestUser(t *testing.T) {
	if User(context.Background()) != "" || User(WithUser(context.Background(), "u1")) != "u1" {
		t.Fatal("identity")
	}
}

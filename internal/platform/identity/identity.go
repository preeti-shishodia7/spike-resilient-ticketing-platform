// Package identity carries the signed-in user through a request's context. The auth
// middleware sets it from a verified token; handlers read it and never trust a user id
// from the request body.
package identity

import "context"

type key struct{}

// WithUser returns ctx carrying user.
func WithUser(ctx context.Context, user string) context.Context {
	return context.WithValue(ctx, key{}, user)
}

// User returns the signed-in user, or "" if none.
func User(ctx context.Context) string {
	u, _ := ctx.Value(key{}).(string)
	return u
}

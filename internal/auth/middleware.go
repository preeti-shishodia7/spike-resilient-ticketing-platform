package auth

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"time"

	"ticketing/internal/platform/httpx"
	"ticketing/internal/platform/identity"
)

// AdminHeader carries the operator token on operator routes.
const AdminHeader = "X-Admin-Token"

// Guard checks access tokens locally on every protected route (no lookup).
type Guard struct {
	v     *Verifier
	grace time.Duration
}

// NewGuard returns a guard. grace is the purchase grace (docs/08 §8.3).
func NewGuard(v *Verifier, grace time.Duration) *Guard { return &Guard{v: v, grace: grace} }

// Require lets a request through only with a valid, unexpired access token; the user
// comes from the token. 401 otherwise.
func (g *Guard) Require(next http.HandlerFunc) http.HandlerFunc { return g.check(next, 0) }

// RequireWithGrace is Require, but accepts a token up to the purchase grace past its
// expiry (checkout, cancel and order status).
func (g *Guard) RequireWithGrace(next http.HandlerFunc) http.HandlerFunc {
	return g.check(next, g.grace)
}

func (g *Guard) check(next http.HandlerFunc, grace time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || token == "" {
			unauthorized(w, "UNAUTHENTICATED")
			return
		}
		c, err := g.v.Verify(token, grace)
		if errors.Is(err, ErrExpired) {
			unauthorized(w, "TOKEN_EXPIRED")
			return
		}
		if err != nil {
			unauthorized(w, "UNAUTHENTICATED")
			return
		}
		next(w, r.WithContext(identity.WithUser(r.Context(), c.Sub)))
	}
}

func unauthorized(w http.ResponseWriter, msg string) {
	w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
	httpx.Error(w, 401, msg)
}

// AdminOnly protects operator routes with a shared token from a Kubernetes secret:
// 401 without the header, 403 with a wrong one, and always 403 when no token is set.
func AdminOnly(token string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get(AdminHeader)
		switch {
		case got == "":
			httpx.Error(w, 401, "ADMIN_TOKEN_REQUIRED")
		case token == "" || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1:
			httpx.Error(w, 403, "FORBIDDEN")
		default:
			next(w, r)
		}
	}
}

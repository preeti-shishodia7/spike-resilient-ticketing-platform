package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/httpx"
)

// Tables of the auth service's own store.
const (
	UsersTable    = "users"
	SessionsTable = "sessions"
)

var authOutcomes = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "auth_requests_total", Help: "Sign-up, sign-in and refresh outcomes."}, []string{"op", "result"})

// Config are the service's settings.
type Config struct {
	Params        Params
	RefreshTTL    time.Duration // sliding refresh-token life (30 days)
	HashSlots     int           // password hashes at once: the capped sign-in pool
	FailuresMax   int           // failed sign-ins per account per window, then a lock
	FailureWindow time.Duration // window and lock length (15 min)
	IPFailuresMax int           // failed sign-ins per client IP per window, per pod
	TrustProxy    bool          // take the client IP from X-Forwarded-For (only behind a trusted proxy)
	DemoRoutes    bool          // serve the demo-only token route
}

// Service serves the auth routes.
type Service struct {
	cfg    Config
	db     *dynamodb.Store
	signer *Signer
	bot    *Turnstile
	slots  chan struct{}
	dummy  string // hash checked for an unknown user, so both answers take as long
	now    func() time.Time

	mu    sync.Mutex
	ipBad map[string]int
	ipWin time.Time
}

// NewService returns the auth service.
func NewService(cfg Config, db *dynamodb.Store, signer *Signer, bot *Turnstile) *Service {
	return &Service{cfg: cfg, db: db, signer: signer, bot: bot, slots: make(chan struct{}, max(cfg.HashSlots, 1)),
		dummy: Hash(cfg.Params, "not-a-real-password"), now: time.Now, ipBad: map[string]int{}}
}

var userIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{3,64}$`)

type credentials struct {
	UserID         string `json:"user_id"`
	Password       string `json:"password"`
	TurnstileToken string `json:"turnstile_token"`
}

// Signup serves POST /v1/users: creates an account. 201, or 409 if the user id is taken.
func (s *Service) Signup(w http.ResponseWriter, r *http.Request) {
	var c credentials
	if json.NewDecoder(r.Body).Decode(&c) != nil || !userIDPattern.MatchString(c.UserID) {
		httpx.Error(w, 400, "user_id: 3-64 of A-Z a-z 0-9 . _ -")
		return
	}
	if len(c.Password) < MinPasswordLen || len(c.Password) > 128 {
		httpx.Error(w, 400, fmt.Sprintf("password: %d to 128 characters", MinPasswordLen))
		return
	}
	if !s.botCheck(w, r, c.TurnstileToken, "signup") {
		return
	}
	release, ok := s.slot(w, "signup")
	if !ok {
		return
	}
	hash := Hash(s.cfg.Params, c.Password)
	release()
	created, err := s.db.PutNew(r.Context(), UsersTable, map[string]string{"pk": c.UserID, "hash": hash,
		"created_at": s.now().UTC().Format(time.RFC3339), "failures": "0:0"})
	switch {
	case err != nil:
		s.fail(w, "signup", 503, "AUTH_UNAVAILABLE")
	case !created:
		s.fail(w, "signup", 409, "USER_EXISTS")
	default:
		authOutcomes.WithLabelValues("signup", "ok").Inc()
		slog.InfoContext(r.Context(), "signup", "user_id", c.UserID)
		httpx.WriteJSON(w, 201, map[string]string{"user_id": c.UserID})
	}
}

// SignIn serves POST /v1/sessions: Turnstile first, then the password. Unknown user and
// wrong password get the same 401.
func (s *Service) SignIn(w http.ResponseWriter, r *http.Request) {
	var c credentials
	if json.NewDecoder(r.Body).Decode(&c) != nil || c.UserID == "" || len(c.Password) > 128 {
		httpx.Error(w, 400, "user_id, password and turnstile_token required")
		return
	}
	ip := s.clientIP(r)
	if s.ipBlocked(ip) {
		w.Header().Set("Retry-After", fmt.Sprint(int(s.cfg.FailureWindow.Seconds())))
		s.fail(w, "signin", 429, "TOO_MANY_ATTEMPTS")
		return
	}
	if !s.botCheck(w, r, c.TurnstileToken, "signin") {
		return
	}
	release, ok := s.slot(w, "signin")
	if !ok {
		return
	}
	u, err := s.db.Get(r.Context(), UsersTable, c.UserID)
	if err != nil {
		release()
		s.fail(w, "signin", 503, "AUTH_UNAVAILABLE")
		return
	}
	count, since := parseFailures(u["failures"])
	locked := count >= s.cfg.FailuresMax && s.now().Before(since.Add(s.cfg.FailureWindow))
	var good bool
	if u == nil || locked {
		_, _ = Verify(s.dummy, c.Password) // same work, same answer
	} else {
		good, _ = Verify(u["hash"], c.Password)
	}
	release()
	if !good {
		s.ipFailed(ip)
		if u != nil && !locked {
			s.accountFailed(r.Context(), c.UserID, u["failures"], count, since)
		}
		s.fail(w, "signin", 401, "INVALID_CREDENTIALS")
		return
	}
	if count > 0 {
		_, _ = s.db.SetIf(r.Context(), UsersTable, c.UserID, "failures", u["failures"], "0:0")
	}
	s.newSession(w, r.Context(), c.UserID)
}

// Refresh serves POST /v1/sessions/refresh: rotates the refresh token on every use;
// presenting an old one ends the session (token theft is assumed).
func (s *Service) Refresh(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	sid, secret, ok := strings.Cut(req.RefreshToken, ".")
	if !ok || sid == "" || secret == "" {
		s.fail(w, "refresh", 401, "INVALID_REFRESH_TOKEN")
		return
	}
	sess, err := s.db.Get(r.Context(), SessionsTable, sid)
	if err != nil {
		s.fail(w, "refresh", 503, "AUTH_UNAVAILABLE")
		return
	}
	if sess == nil || sess["revoked"] == "1" {
		s.fail(w, "refresh", 401, "INVALID_REFRESH_TOKEN")
		return
	}
	hash, expStr, _ := strings.Cut(sess["refresh"], ":")
	exp, _ := strconv.ParseInt(expStr, 10, 64)
	if hash != digest(secret) { // reuse of a rotated token: end the session
		_, _ = s.db.SetIf(r.Context(), SessionsTable, sid, "revoked", "0", "1")
		s.fail(w, "refresh", 401, "INVALID_REFRESH_TOKEN")
		return
	}
	if s.now().Unix() > exp {
		s.fail(w, "refresh", 401, "INVALID_REFRESH_TOKEN")
		return
	}
	next, nextSecret := s.refreshValue()
	if rotated, err := s.db.SetIf(r.Context(), SessionsTable, sid, "refresh", sess["refresh"], next); err != nil || !rotated {
		s.fail(w, "refresh", 401, "INVALID_REFRESH_TOKEN")
		return
	}
	s.tokens(w, "refresh", sess["user_id"], sid, sid+"."+nextSecret)
}

// DemoTokens serves POST /v1/admin/demo-tokens (demo only, admin token required):
// access tokens for load-test users "<prefix>-0" … without password hashing.
func (s *Service) DemoTokens(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.DemoRoutes {
		http.NotFound(w, r)
		return
	}
	var req struct {
		Prefix string `json:"prefix"`
		Count  int    `json:"count"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || !userIDPattern.MatchString(req.Prefix) || req.Count < 1 || req.Count > 50000 {
		httpx.Error(w, 400, "prefix and count 1..50000 required")
		return
	}
	out := make([]string, req.Count)
	for i := range out {
		t, _, err := s.signer.Issue(fmt.Sprintf("%s-%d", req.Prefix, i), "demo-loadtest")
		if err != nil {
			httpx.Error(w, 500, "SIGNING_FAILED")
			return
		}
		out[i] = t
	}
	httpx.WriteJSON(w, 200, map[string]any{"tokens": out})
}

func (s *Service) newSession(w http.ResponseWriter, ctx context.Context, user string) {
	sid := "s-" + httpx.NewID()
	value, secret := s.refreshValue()
	if _, err := s.db.PutNew(ctx, SessionsTable, map[string]string{"pk": sid, "user_id": user, "refresh": value, "revoked": "0",
		"created_at": s.now().UTC().Format(time.RFC3339)}); err != nil {
		s.fail(w, "signin", 503, "AUTH_UNAVAILABLE")
		return
	}
	slog.InfoContext(ctx, "signin", "user_id", user, "session_id", sid)
	s.tokens(w, "signin", user, sid, sid+"."+secret)
}

func (s *Service) tokens(w http.ResponseWriter, op, user, sid, refresh string) {
	access, exp, err := s.signer.Issue(user, sid)
	if err != nil {
		s.fail(w, op, 500, "SIGNING_FAILED")
		return
	}
	authOutcomes.WithLabelValues(op, "ok").Inc()
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, 200, map[string]any{"access_token": access, "token_type": "Bearer",
		"expires_in": int(exp.Sub(s.now()).Seconds()), "refresh_token": refresh, "user_id": user})
}

// refreshValue returns the stored value (hash:expiry) and the secret for the client.
// Only the hash is stored; the raw token is never stored or logged.
func (s *Service) refreshValue() (string, string) {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	secret := raw.EncodeToString(b)
	return digest(secret) + ":" + fmt.Sprint(s.now().Add(s.cfg.RefreshTTL).Unix()), secret
}

func digest(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func (s *Service) botCheck(w http.ResponseWriter, r *http.Request, token, op string) bool {
	err := s.bot.Check(r.Context(), token, s.clientIP(r))
	switch {
	case errors.Is(err, ErrBotCheckBusy):
		w.Header().Set("Retry-After", "2")
		s.fail(w, op, 503, "SIGN_IN_BUSY") // fail closed
		return false
	case err != nil:
		s.fail(w, op, 400, "BOT_CHECK_FAILED")
		return false
	}
	return true
}

// slot takes one of the capped hashing slots, or answers 503 at once.
func (s *Service) slot(w http.ResponseWriter, op string) (func(), bool) {
	select {
	case s.slots <- struct{}{}:
		return func() { <-s.slots }, true
	default:
		w.Header().Set("Retry-After", "1")
		s.fail(w, op, 503, "OVERLOADED")
		return nil, false
	}
}

func (s *Service) fail(w http.ResponseWriter, op string, code int, msg string) {
	authOutcomes.WithLabelValues(op, strings.ToLower(msg)).Inc()
	httpx.Error(w, code, msg)
}

// failures is "count:window-start-unix".
func parseFailures(v string) (int, time.Time) {
	var n int
	var since int64
	_, _ = fmt.Sscanf(v, "%d:%d", &n, &since)
	return n, time.Unix(since, 0)
}

func (s *Service) accountFailed(ctx context.Context, user, old string, count int, since time.Time) {
	now := s.now()
	if now.After(since.Add(s.cfg.FailureWindow)) {
		count, since = 0, now
	}
	_, _ = s.db.SetIf(ctx, UsersTable, user, "failures", old, fmt.Sprintf("%d:%d", count+1, since.Unix()))
}

func (s *Service) clientIP(r *http.Request) string {
	if s.cfg.TrustProxy {
		if f := r.Header.Get("X-Forwarded-For"); f != "" {
			ip, _, _ := strings.Cut(f, ",")
			return strings.TrimSpace(ip)
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (s *Service) ipRoll() {
	if now := s.now(); now.After(s.ipWin.Add(s.cfg.FailureWindow)) {
		s.ipBad, s.ipWin = map[string]int{}, now
	}
}

func (s *Service) ipBlocked(ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ipRoll()
	return s.ipBad[ip] >= s.cfg.IPFailuresMax
}

func (s *Service) ipFailed(ip string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ipRoll()
	s.ipBad[ip]++
}

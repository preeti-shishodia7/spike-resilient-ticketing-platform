package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"ticketing/internal/platform/dynamodb"
	"ticketing/internal/platform/identity"
	"ticketing/internal/platform/testkit"
)

var cheap = Params{Time: 1, MemoryKiB: 64, Threads: 1}

func TestPassword(t *testing.T) {
	h := Hash(cheap, "correct horse battery")
	tests := []struct {
		name, hash, pw string
		ok             bool
		err            bool
	}{
		{"right", h, "correct horse battery", true, false},
		{"wrong", h, "correct horse batterY", false, false},
		{"not argon2id", "$bcrypt$x", "x", false, true},
		{"bad params", "$argon2id$v=19$m=x$a$b", "x", false, true},
		{"bad salt", "$argon2id$v=19$m=64,t=1,p=1$!!$AA", "x", false, true},
	}
	for _, tt := range tests {
		ok, err := Verify(tt.hash, tt.pw)
		if ok != tt.ok || (err != nil) != tt.err {
			t.Errorf("%s: %v %v", tt.name, ok, err)
		}
	}
	if a, b := Hash(cheap, "same"), Hash(cheap, "same"); a == b {
		t.Error("salt must differ")
	}
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestTokens(t *testing.T) {
	k := newKey(t)
	s := NewSigner(k, 15*time.Minute)
	v := NewVerifier(&k.PublicKey)
	tok, _, err := s.Issue("u1", "s1")
	if err != nil {
		t.Fatal(err)
	}
	other, _, _ := NewSigner(newKey(t), time.Minute).Issue("u1", "s1")
	parts := strings.Split(tok, ".")
	forged := parts[0] + "." + raw.EncodeToString([]byte(`{"sub":"admin","iss":"ticketing-auth","aud":"ticketing","exp":9999999999}`)) + "." + parts[2]
	tests := []struct {
		name  string
		token string
		now   time.Duration
		grace time.Duration
		err   error
	}{
		{"valid", tok, 0, 0, nil},
		{"expired", tok, 16 * time.Minute, 0, ErrExpired},
		{"expired, within grace", tok, 50 * time.Minute, 45 * time.Minute, nil},
		{"past grace", tok, 61 * time.Minute, 45 * time.Minute, ErrExpired},
		{"other key", other, 0, 0, ErrInvalidToken},
		{"forged claims", forged, 0, 0, ErrInvalidToken},
		{"garbage", "a.b", 0, 0, ErrInvalidToken},
		{"bad base64", "!.!.!", 0, 0, ErrInvalidToken},
	}
	for _, tt := range tests {
		v.now = func() time.Time { return time.Now().Add(tt.now) }
		c, err := v.Verify(tt.token, tt.grace)
		if !errors.Is(err, tt.err) {
			t.Errorf("%s: %v", tt.name, err)
		}
		if err == nil && (c.Sub != "u1" || c.Sid != "s1") {
			t.Errorf("%s: claims %+v", tt.name, c)
		}
	}
}

func TestParseKeys(t *testing.T) {
	k := newKey(t)
	sec1, _ := x509.MarshalECPrivateKey(k)
	pkcs8, _ := x509.MarshalPKCS8PrivateKey(k)
	pub, _ := x509.MarshalPKIXPublicKey(&k.PublicKey)
	p384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	p384der, _ := x509.MarshalECPrivateKey(p384)
	p384pub, _ := x509.MarshalPKIXPublicKey(&p384.PublicKey)
	enc := func(typ string, b []byte) []byte { return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: b}) }
	for _, tt := range []struct {
		name string
		in   []byte
		ok   bool
	}{{"sec1", enc("EC PRIVATE KEY", sec1), true}, {"pkcs8", enc("PRIVATE KEY", pkcs8), true},
		{"not pem", []byte("x"), false}, {"junk", enc("PRIVATE KEY", []byte("x")), false}, {"P-384", enc("EC PRIVATE KEY", p384der), false}} {
		if _, err := ParsePrivateKey(tt.in); (err == nil) != tt.ok {
			t.Errorf("private %s: %v", tt.name, err)
		}
	}
	for _, tt := range []struct {
		name string
		in   []byte
		ok   bool
	}{{"p256", enc("PUBLIC KEY", pub), true}, {"not pem", []byte("x"), false}, {"junk", enc("PUBLIC KEY", []byte("x")), false},
		{"P-384", enc("PUBLIC KEY", p384pub), false}} {
		if _, err := ParsePublicKey(tt.in); (err == nil) != tt.ok {
			t.Errorf("public %s: %v", tt.name, err)
		}
	}
}

// turnstileStub accepts only "demo-pass", like the emulator's stand-in.
func turnstileStub(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		_, _ = w.Write([]byte(`{"success":` + map[bool]string{true: "true", false: "false"}[r.Form.Get("response") == "demo-pass"] + `}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

type rig struct {
	svc *Service
	db  *testkit.Dynamo
	mux *http.ServeMux
	now time.Time
}

func newRig(t *testing.T, cfg Config) *rig {
	t.Helper()
	if cfg.Params == (Params{}) {
		cfg.Params = cheap
	}
	cfg.RefreshTTL, cfg.FailuresMax, cfg.FailureWindow = 30*24*time.Hour, 3, 15*time.Minute
	if cfg.IPFailuresMax == 0 {
		cfg.IPFailuresMax = 100
	}
	if cfg.HashSlots == 0 {
		cfg.HashSlots = 4
	}
	ts := turnstileStub(t)
	db := testkit.NewDynamo()
	rg := &rig{db: db, now: time.Now()}
	rg.svc = NewService(cfg, &dynamodb.Store{API: db}, NewSigner(newKey(t), 15*time.Minute), &Turnstile{URL: ts.URL, Secret: "s", Client: ts.Client()})
	rg.svc.now = func() time.Time { return rg.now }
	rg.mux = http.NewServeMux()
	rg.mux.HandleFunc("POST /v1/users", rg.svc.Signup)
	rg.mux.HandleFunc("POST /v1/sessions", rg.svc.SignIn)
	rg.mux.HandleFunc("POST /v1/sessions/refresh", rg.svc.Refresh)
	rg.mux.HandleFunc("POST /v1/admin/demo-tokens", rg.svc.DemoTokens)
	return rg
}

func (rg *rig) do(path, body string, hdr ...string) (int, map[string]any) {
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	rg.mux.ServeHTTP(rec, req)
	out := map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestSignupAndSignIn(t *testing.T) {
	rg := newRig(t, Config{})
	steps := []struct {
		name, path, body string
		code             int
		errMsg           string
	}{
		{"bad user id", "/v1/users", `{"user_id":"a","password":"0123456789","turnstile_token":"demo-pass"}`, 400, ""},
		{"short password", "/v1/users", `{"user_id":"alice","password":"short","turnstile_token":"demo-pass"}`, 400, ""},
		{"bot check failed", "/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"nope"}`, 400, "BOT_CHECK_FAILED"},
		{"signup", "/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`, 201, ""},
		{"taken", "/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`, 409, "USER_EXISTS"},
		{"bad body", "/v1/sessions", `{`, 400, ""},
		{"no bot token", "/v1/sessions", `{"user_id":"alice","password":"0123456789"}`, 400, "BOT_CHECK_FAILED"},
		{"wrong password", "/v1/sessions", `{"user_id":"alice","password":"wrong-password","turnstile_token":"demo-pass"}`, 401, "INVALID_CREDENTIALS"},
		{"unknown user: same answer", "/v1/sessions", `{"user_id":"bob","password":"0123456789","turnstile_token":"demo-pass"}`, 401, "INVALID_CREDENTIALS"},
		{"sign in", "/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`, 200, ""},
	}
	for _, s := range steps {
		code, body := rg.do(s.path, s.body)
		if code != s.code || (s.errMsg != "" && body["error"] != s.errMsg) {
			t.Fatalf("%s: %d %v", s.name, code, body)
		}
	}
	// Only a hash is stored, never the password.
	for _, k := range rg.db.Keys(UsersTable) {
		s := &dynamodb.Store{API: rg.db}
		u, _ := s.Get(t.Context(), UsersTable, k)
		if strings.Contains(u["hash"], "0123456789") || !strings.HasPrefix(u["hash"], "$argon2id$") || u["failures"] != "0:0" {
			t.Fatalf("stored %v", u)
		}
	}
}

func TestAccountLockAndIPCap(t *testing.T) {
	rg := newRig(t, Config{IPFailuresMax: 5})
	rg.do("/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	bad := `{"user_id":"alice","password":"wrong-password","turnstile_token":"demo-pass"}`
	good := `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`
	for range 3 {
		rg.do("/v1/sessions", bad, "X-Forwarded-For", "10.0.0.1")
	}
	if code, body := rg.do("/v1/sessions", good, "X-Forwarded-For", "10.0.0.2"); code != 401 || body["error"] != "INVALID_CREDENTIALS" {
		t.Fatalf("locked account must look like a wrong password: %d %v", code, body)
	}
	rg.now = rg.now.Add(16 * time.Minute)
	if code, _ := rg.do("/v1/sessions", good); code != 200 {
		t.Fatalf("lock must end after the window: %d", code)
	}
	// Per-IP cap: TrustProxy off, so every request here comes from the same RemoteAddr.
	for range 5 {
		rg.do("/v1/sessions", `{"user_id":"x`+"y"+`","password":"wrong-password","turnstile_token":"demo-pass"}`)
	}
	if code, body := rg.do("/v1/sessions", good); code != 429 || body["error"] != "TOO_MANY_ATTEMPTS" {
		t.Fatalf("ip cap: %d %v", code, body)
	}
}

func TestRefreshRotation(t *testing.T) {
	rg := newRig(t, Config{})
	rg.do("/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	_, s := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	first := s["refresh_token"].(string)
	code, r1 := rg.do("/v1/sessions/refresh", `{"refresh_token":"`+first+`"}`)
	if code != 200 || r1["refresh_token"] == first || r1["access_token"] == "" {
		t.Fatalf("refresh %d %v", code, r1)
	}
	// Raw refresh tokens are never stored.
	for _, k := range rg.db.Keys(SessionsTable) {
		st, _ := (&dynamodb.Store{API: rg.db}).Get(t.Context(), SessionsTable, k)
		if strings.Contains(st["refresh"], strings.SplitN(r1["refresh_token"].(string), ".", 2)[1]) {
			t.Fatal("raw refresh token stored")
		}
	}
	// Reusing the old token ends the session: the new one stops working too.
	if code, _ := rg.do("/v1/sessions/refresh", `{"refresh_token":"`+first+`"}`); code != 401 {
		t.Fatalf("reuse: %d", code)
	}
	if code, _ := rg.do("/v1/sessions/refresh", `{"refresh_token":"`+r1["refresh_token"].(string)+`"}`); code != 401 {
		t.Fatalf("session must be revoked after reuse: %d", code)
	}
	for _, tok := range []string{"", "nodot", "s-missing.x"} {
		if code, _ := rg.do("/v1/sessions/refresh", `{"refresh_token":"`+tok+`"}`); code != 401 {
			t.Fatalf("%q: %d", tok, code)
		}
	}
	// Expired refresh token.
	_, s2 := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	rg.now = rg.now.Add(31 * 24 * time.Hour)
	if code, _ := rg.do("/v1/sessions/refresh", `{"refresh_token":"`+s2["refresh_token"].(string)+`"}`); code != 401 {
		t.Fatalf("expired refresh: %d", code)
	}
}

// Sign-in runs on its own capped pool: with every hashing slot taken, the next
// sign-in is refused at once with 503 OVERLOADED instead of queueing.
func TestSignInPoolIsCapped(t *testing.T) {
	rg := newRig(t, Config{HashSlots: 1})
	rg.do("/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	rg.svc.slots <- struct{}{} // a sign-in in progress holds the only slot
	code, body := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	if code != 503 || body["error"] != "OVERLOADED" {
		t.Fatalf("got %d %v", code, body)
	}
	if code, _ := rg.do("/v1/users", `{"user_id":"bob","password":"0123456789","turnstile_token":"demo-pass"}`); code != 503 {
		t.Fatalf("signup shares the pool: %d", code)
	}
	<-rg.svc.slots
	if code, _ := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`); code != 200 {
		t.Fatalf("after the slot frees: %d", code)
	}
}

func TestTurnstileFailsClosed(t *testing.T) {
	rg := newRig(t, Config{})
	rg.svc.bot.URL = "http://127.0.0.1:1/siteverify"
	if code, body := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`); code != 503 || body["error"] != "SIGN_IN_BUSY" {
		t.Fatalf("unreachable siteverify: %d %v", code, body)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	defer bad.Close()
	rg.svc.bot.URL = bad.URL
	if code, _ := rg.do("/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`); code != 503 {
		t.Fatalf("siteverify 500: %d", code)
	}
	rg.svc.bot.URL = "://bad"
	if err := rg.svc.bot.Check(t.Context(), "demo-pass", ""); !errors.Is(err, ErrBotCheckBusy) {
		t.Fatal(err)
	}
}

func TestStoreDown(t *testing.T) {
	rg := newRig(t, Config{})
	rg.do("/v1/users", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`)
	rg.db.Fail = testkit.ErrDown
	for _, tt := range []struct{ path, body string }{
		{"/v1/users", `{"user_id":"bob","password":"0123456789","turnstile_token":"demo-pass"}`},
		{"/v1/sessions", `{"user_id":"alice","password":"0123456789","turnstile_token":"demo-pass"}`},
		{"/v1/sessions/refresh", `{"refresh_token":"s-1.x"}`},
	} {
		if code, _ := rg.do(tt.path, tt.body); code != 503 {
			t.Fatalf("%s with store down: %d", tt.path, code)
		}
	}
}

func TestDemoTokens(t *testing.T) {
	rg := newRig(t, Config{})
	if code, _ := rg.do("/v1/admin/demo-tokens", `{"prefix":"load","count":3}`); code != 404 {
		t.Fatal("demo route must be off by default")
	}
	rg.svc.cfg.DemoRoutes = true
	if code, _ := rg.do("/v1/admin/demo-tokens", `{"prefix":"load","count":0}`); code != 400 {
		t.Fatal("count")
	}
	code, body := rg.do("/v1/admin/demo-tokens", `{"prefix":"load","count":3}`)
	if code != 200 || len(body["tokens"].([]any)) != 3 {
		t.Fatalf("%d %v", code, body)
	}
}

func TestGuardAndAdmin(t *testing.T) {
	k := newKey(t)
	s := NewSigner(k, 15*time.Minute)
	v := NewVerifier(&k.PublicKey)
	g := NewGuard(v, 45*time.Minute)
	tok, _, _ := s.Issue("u1", "s1")
	var seen string
	h := func(_ http.ResponseWriter, r *http.Request) { seen = identity.User(r.Context()) }
	tests := []struct {
		name    string
		handler http.HandlerFunc
		auth    string
		later   time.Duration
		code    int
	}{
		{"no token", g.Require(h), "", 0, 401},
		{"not bearer", g.Require(h), "Basic x", 0, 401},
		{"garbage", g.Require(h), "Bearer x.y.z", 0, 401},
		{"valid", g.Require(h), "Bearer " + tok, 0, 200},
		{"expired", g.Require(h), "Bearer " + tok, 20 * time.Minute, 401},
		{"expired, purchase grace", g.RequireWithGrace(h), "Bearer " + tok, 20 * time.Minute, 200},
	}
	for _, tt := range tests {
		v.now = func() time.Time { return time.Now().Add(tt.later) }
		seen = ""
		req := httptest.NewRequest("GET", "/", nil)
		if tt.auth != "" {
			req.Header.Set("Authorization", tt.auth)
		}
		rec := httptest.NewRecorder()
		tt.handler(rec, req)
		if rec.Code != tt.code || (tt.code == 200 && seen != "u1") {
			t.Errorf("%s: %d user %q", tt.name, rec.Code, seen)
		}
		if tt.code == 401 && rec.Header().Get("WWW-Authenticate") == "" {
			t.Errorf("%s: no WWW-Authenticate", tt.name)
		}
	}
	for _, tt := range []struct {
		configured, sent string
		code             int
	}{{"secret", "", 401}, {"secret", "wrong", 403}, {"", "anything", 403}, {"secret", "secret", 200}} {
		req := httptest.NewRequest("GET", "/", nil)
		if tt.sent != "" {
			req.Header.Set(AdminHeader, tt.sent)
		}
		rec := httptest.NewRecorder()
		AdminOnly(tt.configured, func(http.ResponseWriter, *http.Request) {})(rec, req)
		if rec.Code != tt.code {
			t.Errorf("admin %q/%q: %d", tt.configured, tt.sent, rec.Code)
		}
	}
}

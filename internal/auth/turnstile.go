package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// Turnstile errors. Both fail closed: no sign-in without a passed check.
var (
	ErrBotCheckFailed = errors.New("bot check failed")
	ErrBotCheckBusy   = errors.New("bot check unavailable")
)

// Turnstile checks a Cloudflare Turnstile token with siteverify before any password
// work. In the reference implementation the URL points at the emulator's stand-in,
// which accepts only "demo-pass".
type Turnstile struct {
	URL    string
	Secret string
	Client *http.Client // its Timeout is the check's timeout (docs/03 §3.5: 2 s)
}

// Check returns nil only if siteverify says success.
func (t *Turnstile) Check(ctx context.Context, token, remoteIP string) error {
	if token == "" {
		return ErrBotCheckFailed
	}
	form := url.Values{"secret": {t.Secret}, "response": {token}, "remoteip": {remoteIP}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return ErrBotCheckBusy
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := t.Client.Do(req)
	if err != nil {
		return ErrBotCheckBusy
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Success bool `json:"success"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&out) != nil {
		return ErrBotCheckBusy
	}
	if !out.Success {
		return ErrBotCheckFailed
	}
	return nil
}

// Package payments is the PSP side: the PSP client with its circuit breaker and
// status query, webhook signatures, and the webhook handler.
package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// SignatureHeader carries the HMAC-SHA256 of the raw webhook body.
const SignatureHeader = "X-PSP-Signature"

// Sign returns the hex HMAC-SHA256 of body under secret.
func Sign(secret string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Verify reports whether sig is the signature of body. An empty secret verifies nothing.
func Verify(secret string, body []byte, sig string) bool {
	return secret != "" && hmac.Equal([]byte(Sign(secret, body)), []byte(sig))
}

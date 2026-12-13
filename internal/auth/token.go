package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"time"
)

// Token issuer and audience.
const (
	Issuer   = "ticketing-auth"
	Audience = "ticketing"
)

// Claims are the access token's claims.
type Claims struct {
	Sub string `json:"sub"` // account
	Sid string `json:"sid"` // session
	Iss string `json:"iss"`
	Aud string `json:"aud"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

// Token errors.
var (
	ErrInvalidToken = errors.New("invalid token")
	ErrExpired      = errors.New("token expired")
)

var raw = base64.RawURLEncoding

// Signer issues ES256 access tokens.
type Signer struct {
	key *ecdsa.PrivateKey
	kid string
	ttl time.Duration
	now func() time.Time
}

// NewSigner returns a signer for key, with tokens valid for ttl.
func NewSigner(key *ecdsa.PrivateKey, ttl time.Duration) *Signer {
	return &Signer{key: key, kid: KeyID(&key.PublicKey), ttl: ttl, now: time.Now}
}

// Issue returns a signed access token for user and session, and its expiry.
func (s *Signer) Issue(user, sid string) (string, time.Time, error) {
	now := s.now()
	exp := now.Add(s.ttl)
	h, _ := json.Marshal(map[string]string{"alg": "ES256", "typ": "JWT", "kid": s.kid})
	c, _ := json.Marshal(Claims{Sub: user, Sid: sid, Iss: Issuer, Aud: Audience, Iat: now.Unix(), Exp: exp.Unix()})
	signing := raw.EncodeToString(h) + "." + raw.EncodeToString(c)
	sum := sha256.Sum256([]byte(signing))
	r, sg, err := ecdsa.Sign(rand.Reader, s.key, sum[:])
	if err != nil {
		return "", time.Time{}, err
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	sg.FillBytes(sig[32:])
	return signing + "." + raw.EncodeToString(sig), exp, nil
}

// Verifier checks access tokens locally with the public key: no call to the auth
// service on any request.
type Verifier struct {
	pub *ecdsa.PublicKey
	kid string
	now func() time.Time
}

// NewVerifier returns a verifier for pub.
func NewVerifier(pub *ecdsa.PublicKey) *Verifier {
	return &Verifier{pub: pub, kid: KeyID(pub), now: time.Now}
}

// Verify checks signature, issuer, audience and expiry. grace extends the expiry
// (the purchase grace, docs/08 §8.3); 0 for none.
func (v *Verifier) Verify(token string, grace time.Duration) (Claims, error) {
	var c Claims
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return c, ErrInvalidToken
	}
	hb, err1 := raw.DecodeString(parts[0])
	cb, err2 := raw.DecodeString(parts[1])
	sig, err3 := raw.DecodeString(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || len(sig) != 64 {
		return c, ErrInvalidToken
	}
	var h struct{ Alg, Kid string }
	if json.Unmarshal(hb, &h) != nil || h.Alg != "ES256" || h.Kid != v.kid {
		return c, ErrInvalidToken
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(v.pub, sum[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		return c, ErrInvalidToken
	}
	if json.Unmarshal(cb, &c) != nil || c.Iss != Issuer || c.Aud != Audience || c.Sub == "" {
		return c, ErrInvalidToken
	}
	if v.now().After(time.Unix(c.Exp, 0).Add(grace)) {
		return c, ErrExpired
	}
	return c, nil
}

// KeyID is the key's thumbprint (first 16 hex chars of SHA-256 of the public key).
func KeyID(pub *ecdsa.PublicKey) string {
	der, _ := x509.MarshalPKIXPublicKey(pub)
	sum := sha256.Sum256(der)
	return strings.ToLower(raw.EncodeToString(sum[:])[:16])
}

// ParsePrivateKey reads a PEM EC private key (SEC 1 or PKCS #8) on P-256.
func ParsePrivateKey(pemBytes []byte) (*ecdsa.PrivateKey, error) {
	b, _ := pem.Decode(pemBytes)
	if b == nil {
		return nil, errors.New("no PEM block")
	}
	if k, err := x509.ParseECPrivateKey(b.Bytes); err == nil {
		return onP256(k)
	}
	k, err := x509.ParsePKCS8PrivateKey(b.Bytes)
	if err != nil {
		return nil, err
	}
	ek, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("not an EC key")
	}
	return onP256(ek)
}

// ParsePublicKey reads a PEM EC public key on P-256.
func ParsePublicKey(pemBytes []byte) (*ecdsa.PublicKey, error) {
	b, _ := pem.Decode(pemBytes)
	if b == nil {
		return nil, errors.New("no PEM block")
	}
	k, err := x509.ParsePKIXPublicKey(b.Bytes)
	if err != nil {
		return nil, err
	}
	ek, ok := k.(*ecdsa.PublicKey)
	if !ok || ek.Curve != elliptic.P256() {
		return nil, errors.New("not a P-256 public key")
	}
	return ek, nil
}

func onP256(k *ecdsa.PrivateKey) (*ecdsa.PrivateKey, error) {
	if k.Curve != elliptic.P256() {
		return nil, errors.New("not a P-256 key")
	}
	return k, nil
}

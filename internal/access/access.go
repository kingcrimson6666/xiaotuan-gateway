// Package access separates device login from the cloud computer certificate.
// No account or device name is taken from a product API request.
package access

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	ErrDenied   = errors.New("authorization denied")
	ErrConflict = errors.New("unavailable pairing")
	ErrStore    = errors.New("directory unavailable")
	name        = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
	instance    = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,61}[a-z0-9]$")
)

func Name(v string) bool     { return name.MatchString(v) }
func Instance(v string) bool { return instance.MatchString(v) }
func Secret() string {
	var raw [32]byte
	rand.Read(raw[:])
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

type Person struct {
	Account string
	Device  string
	Epoch   uint64
	Expires time.Time
}
type Binding struct {
	Account    string `json:"account"`
	Instance   string `json:"instance"`
	Generation uint64 `json:"generation"`
}
type Directory interface {
	// Check is also used on open sockets. A disabled or obsolete credential fails closed.
	Check(context.Context, Person) error
	Owner(context.Context, string) (Binding, error)
	Bound(context.Context, string) (Binding, error)
	Pair(context.Context, Person, string) (Binding, error)
	Unbind(context.Context, Person, uint64) error
	Revoke(context.Context, Person, string) error
}
type claims struct {
	Device string `json:"device_id"`
	Epoch  uint64 `json:"epoch"`
	jwt.RegisteredClaims
}
type Verifier struct {
	Issuer, Audience string
	Key              ed25519.PublicKey
}

func (v Verifier) Verify(raw string) (Person, error) {
	if len(raw) > 4096 || v.Issuer == "" || v.Audience == "" || len(v.Key) != ed25519.PublicKeySize {
		return Person{}, ErrDenied
	}
	var c claims
	tok, err := jwt.ParseWithClaims(raw, &c, func(t *jwt.Token) (any, error) {
		if typ, ok := t.Header["typ"].(string); !ok || typ != "at+jwt" {
			return nil, ErrDenied
		}
		return v.Key, nil
	}, jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithIssuer(v.Issuer), jwt.WithAudience(v.Audience), jwt.WithStrictDecoding())
	if err != nil || !tok.Valid || !Name(c.Subject) || !Name(c.Device) || c.Epoch == 0 || c.IssuedAt == nil || c.ExpiresAt == nil || c.ExpiresAt.Sub(c.IssuedAt.Time) > 15*time.Minute || !c.ExpiresAt.After(c.IssuedAt.Time) {
		return Person{}, ErrDenied
	}
	return Person{c.Subject, c.Device, c.Epoch, c.ExpiresAt.Time}, nil
}

// Sign issues a token at the current time. The gateway only needs a public key.
func (v Verifier) Sign(private ed25519.PrivateKey, p Person) (string, error) {
	return v.SignAt(private, p, time.Now())
}

// SignAt lets the issuer use the same clock sample for issue and expiry.
// Validators always enforce their own local time, including issued-at.
func (v Verifier) SignAt(private ed25519.PrivateKey, p Person, issued time.Time) (string, error) {
	if len(private) != ed25519.PrivateKeySize {
		return "", ErrDenied
	}
	t := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims{Device: p.Device, Epoch: p.Epoch, RegisteredClaims: jwt.RegisteredClaims{
		Subject: p.Account, Audience: jwt.ClaimStrings{v.Audience}, Issuer: v.Issuer, IssuedAt: jwt.NewNumericDate(issued), ExpiresAt: jwt.NewNumericDate(p.Expires), ID: Secret(),
	}})
	t.Header["typ"] = "at+jwt"
	return t.SignedString(private)
}
func ParseBearer(s string) string {
	raw, ok := strings.CutPrefix(s, "Bearer ")
	if !ok {
		return ""
	}
	return raw
}
func Digest(s string) []byte { d := sha256.Sum256([]byte(s)); return d[:] }

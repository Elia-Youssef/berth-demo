package token

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

const (
	minimumKeyBytes = 32
	claimsBytes     = 4 * 4
	tagBytes        = sha256.Size
	tokenBytes      = claimsBytes + tagBytes
)

var (
	// ErrInvalidKey reports a signing key shorter than 32 bytes.
	ErrInvalidKey = errors.New("invalid token key")
	// ErrMalformed reports a token that is not an exact, unpadded base64url encoding.
	ErrMalformed = errors.New("malformed token")
	// ErrTampered reports a token whose authentication tag does not match its claims.
	ErrTampered = errors.New("tampered token")
	// ErrStaleEpoch reports authenticated claims for a different pod epoch.
	ErrStaleEpoch = errors.New("stale token epoch")
)

// Claims identify one player's placement in a particular pod lifetime.
type Claims struct {
	Pod     core.PodID
	Session core.SessionID
	Player  core.PlayerID
	Epoch   core.LeaseEpoch
}

// Token is an unpadded base64url capability containing fixed-width claims and
// an HMAC-SHA256 authentication tag.
type Token string

// Issuer creates and verifies deterministic placement capabilities.
type Issuer struct {
	key []byte
}

// NewIssuer constructs an issuer with a private clone of key. Keys shorter
// than 32 bytes are rejected.
func NewIssuer(key []byte) (*Issuer, error) {
	if len(key) < minimumKeyBytes {
		return nil, ErrInvalidKey
	}

	return &Issuer{key: append([]byte(nil), key...)}, nil
}

// Issue returns the deterministic capability for claims.
func (i *Issuer) Issue(claims Claims) Token {
	raw := make([]byte, tokenBytes)
	encodeClaims(raw[:claimsBytes], claims)

	mac := hmac.New(sha256.New, i.key)
	_, _ = mac.Write(raw[:claimsBytes])
	copy(raw[claimsBytes:], mac.Sum(nil))

	return Token(base64.RawURLEncoding.EncodeToString(raw))
}

// Verify authenticates token before requiring its epoch to equal currentEpoch.
func (i *Issuer) Verify(token Token, currentEpoch core.LeaseEpoch) (Claims, error) {
	encoded := string(token)
	if len(encoded) != base64.RawURLEncoding.EncodedLen(tokenBytes) {
		return Claims{}, ErrMalformed
	}

	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(raw) != tokenBytes {
		return Claims{}, ErrMalformed
	}

	mac := hmac.New(sha256.New, i.key)
	_, _ = mac.Write(raw[:claimsBytes])
	expected := mac.Sum(nil)
	if !hmac.Equal(raw[claimsBytes:], expected) {
		return Claims{}, ErrTampered
	}

	claims := decodeClaims(raw[:claimsBytes])
	if claims.Epoch != currentEpoch {
		return Claims{}, ErrStaleEpoch
	}

	return claims, nil
}

func encodeClaims(dst []byte, claims Claims) {
	binary.BigEndian.PutUint32(dst[0:4], uint32(claims.Pod))
	binary.BigEndian.PutUint32(dst[4:8], uint32(claims.Session))
	binary.BigEndian.PutUint32(dst[8:12], uint32(claims.Player))
	binary.BigEndian.PutUint32(dst[12:16], uint32(claims.Epoch))
}

func decodeClaims(src []byte) Claims {
	return Claims{
		Pod:     core.PodID(binary.BigEndian.Uint32(src[0:4])),
		Session: core.SessionID(binary.BigEndian.Uint32(src[4:8])),
		Player:  core.PlayerID(binary.BigEndian.Uint32(src[8:12])),
		Epoch:   core.LeaseEpoch(binary.BigEndian.Uint32(src[12:16])),
	}
}

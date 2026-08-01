package token

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/Elia-Youssef/berth-demo/internal/core"
)

func TestNewIssuerRejectsShortKeys(t *testing.T) {
	for length := 0; length < minimumKeyBytes; length++ {
		issuer, err := NewIssuer(make([]byte, length))
		if !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("NewIssuer(%d-byte key) error = %v, want ErrInvalidKey", length, err)
		}
		if issuer != nil {
			t.Fatalf("NewIssuer(%d-byte key) issuer = %#v, want nil", length, issuer)
		}
	}

	if _, err := NewIssuer(make([]byte, minimumKeyBytes)); err != nil {
		t.Fatalf("NewIssuer(32-byte key): %v", err)
	}
}

func TestIssueIsDeterministicAndVerifiesEveryClaim(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	want := Claims{
		Pod:     core.PodID(0x01020304),
		Session: core.SessionID(0x11121314),
		Player:  core.PlayerID(0x21222324),
		Epoch:   core.LeaseEpoch(0x31323334),
	}

	first := issuer.Issue(want)
	second := issuer.Issue(want)
	if first != second {
		t.Fatalf("retry token differs: %q != %q", first, second)
	}
	if len(first) != base64.RawURLEncoding.EncodedLen(tokenBytes) {
		t.Fatalf("token length = %d, want %d", len(first), base64.RawURLEncoding.EncodedLen(tokenBytes))
	}
	if strings.ContainsRune(string(first), '=') {
		t.Fatalf("token %q contains base64 padding", first)
	}

	got, err := issuer.Verify(first, want.Epoch)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got != want {
		t.Fatalf("Verify claims = %#v, want %#v", got, want)
	}
}

func TestIssueUsesFixedWidthBigEndianClaims(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	issuer := mustIssuer(t, key)
	claims := Claims{
		Pod:     core.PodID(0x01020304),
		Session: core.SessionID(0x11121314),
		Player:  core.PlayerID(0x21222324),
		Epoch:   core.LeaseEpoch(0x31323334),
	}

	raw, err := base64.RawURLEncoding.DecodeString(string(issuer.Issue(claims)))
	if err != nil {
		t.Fatalf("decode issued token: %v", err)
	}
	wantClaims := []byte{
		0x01, 0x02, 0x03, 0x04,
		0x11, 0x12, 0x13, 0x14,
		0x21, 0x22, 0x23, 0x24,
		0x31, 0x32, 0x33, 0x34,
	}
	if string(raw[:claimsBytes]) != string(wantClaims) {
		t.Fatalf("claim bytes = %x, want %x", raw[:claimsBytes], wantClaims)
	}

	wantTag := keyedDigest(key, wantClaims)
	if string(raw[claimsBytes:]) != string(wantTag[:]) {
		t.Fatalf("tag = %x, want %x", raw[claimsBytes:], wantTag)
	}
}

func TestIssuerClonesKey(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	issuer := mustIssuer(t, key)
	claims := Claims{Pod: 1, Session: 2, Player: 3, Epoch: 4}
	want := issuer.Issue(claims)

	for index := range key {
		key[index] ^= 0xff
	}

	if got := issuer.Issue(claims); got != want {
		t.Fatalf("token changed after caller mutated key: got %q, want %q", got, want)
	}
	if _, err := issuer.Verify(want, claims.Epoch); err != nil {
		t.Fatalf("Verify after caller mutated key: %v", err)
	}
}

func TestIssueCapturesClaimsByValue(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	original := Claims{Pod: 1, Session: 2, Player: 3, Epoch: 4}
	input := original
	token := issuer.Issue(input)

	input.Pod = 10
	input.Session = 20
	input.Player = 30
	input.Epoch = 40

	got, err := issuer.Verify(token, original.Epoch)
	if err != nil {
		t.Fatalf("Verify token issued before input mutation: %v", err)
	}
	if got != original {
		t.Fatalf("Verify claims = %#v, want original %#v", got, original)
	}
}

func TestEveryClaimAffectsToken(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	base := Claims{Pod: 1, Session: 2, Player: 3, Epoch: 4}
	wantDifferent := []Claims{
		{Pod: 9, Session: 2, Player: 3, Epoch: 4},
		{Pod: 1, Session: 9, Player: 3, Epoch: 4},
		{Pod: 1, Session: 2, Player: 9, Epoch: 4},
		{Pod: 1, Session: 2, Player: 3, Epoch: 9},
	}

	baseToken := issuer.Issue(base)
	for index, changed := range wantDifferent {
		if got := issuer.Issue(changed); got == baseToken {
			t.Fatalf("claim variant %d produced unchanged token %q", index, got)
		}
	}
}

func TestVerifyRejectsMalformedValues(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	valid := string(issuer.Issue(Claims{Epoch: 1}))
	malformed := []Token{
		"",
		"!",
		Token(valid + "="),
		Token(valid + "\n"),
		Token(valid[:len(valid)-1]),
		Token(valid + "A"),
		Token(base64.RawURLEncoding.EncodeToString(make([]byte, tokenBytes-1))),
		Token(base64.RawURLEncoding.EncodeToString(make([]byte, tokenBytes+1))),
	}

	for index, value := range malformed {
		got, err := issuer.Verify(value, 1)
		if !errors.Is(err, ErrMalformed) {
			t.Fatalf("malformed[%d] error = %v, want ErrMalformed", index, err)
		}
		if got != (Claims{}) {
			t.Fatalf("malformed[%d] claims = %#v, want zero", index, got)
		}
	}
}

func TestVerifyRejectsTamperingBeforeEpochComparison(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	claims := Claims{Pod: 1, Session: 2, Player: 3, Epoch: 4}
	raw := decodeToken(t, issuer.Issue(claims))

	claimTampering := append([]byte(nil), raw...)
	binary.BigEndian.PutUint32(claimTampering[12:16], uint32(claims.Epoch+1))
	assertVerifyError(t, issuer, claimTampering, claims.Epoch, ErrTampered)

	tagTampering := append([]byte(nil), raw...)
	tagTampering[len(tagTampering)-1] ^= 0x01
	assertVerifyError(t, issuer, tagTampering, claims.Epoch+1, ErrTampered)

	otherIssuer := mustIssuer(t, []byte("fedcba9876543210fedcba9876543210"))
	if _, err := otherIssuer.Verify(issuer.Issue(claims), claims.Epoch+1); !errors.Is(err, ErrTampered) {
		t.Fatalf("different-key verification error = %v, want ErrTampered", err)
	}
}

func TestVerifyRequiresExactCurrentEpoch(t *testing.T) {
	issuer := mustIssuer(t, []byte("0123456789abcdef0123456789abcdef"))
	claims := Claims{Pod: 1, Session: 2, Player: 3, Epoch: 7}
	token := issuer.Issue(claims)

	for _, current := range []core.LeaseEpoch{6, 8} {
		got, err := issuer.Verify(token, current)
		if !errors.Is(err, ErrStaleEpoch) {
			t.Fatalf("Verify(current epoch %d) error = %v, want ErrStaleEpoch", current, err)
		}
		if got != (Claims{}) {
			t.Fatalf("Verify(current epoch %d) claims = %#v, want zero", current, got)
		}
	}
}

func mustIssuer(t *testing.T, key []byte) *Issuer {
	t.Helper()
	issuer, err := NewIssuer(key)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	return issuer
}

func decodeToken(t *testing.T, token Token) []byte {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(string(token))
	if err != nil {
		t.Fatalf("decode token: %v", err)
	}
	return raw
}

func assertVerifyError(t *testing.T, issuer *Issuer, raw []byte, epoch core.LeaseEpoch, want error) {
	t.Helper()
	token := Token(base64.RawURLEncoding.EncodeToString(raw))
	got, err := issuer.Verify(token, epoch)
	if !errors.Is(err, want) {
		t.Fatalf("Verify error = %v, want %v", err, want)
	}
	if got != (Claims{}) {
		t.Fatalf("Verify claims = %#v, want zero", got)
	}
}

func keyedDigest(key, message []byte) [sha256.Size]byte {
	innerKey := make([]byte, sha256.BlockSize)
	copy(innerKey, key)
	outerKey := make([]byte, sha256.BlockSize)
	for index := range innerKey {
		outerKey[index] = innerKey[index] ^ 0x5c
		innerKey[index] ^= 0x36
	}

	innerInput := append(innerKey, message...)
	inner := sha256.Sum256(innerInput)
	outerInput := append(outerKey, inner[:]...)
	return sha256.Sum256(outerInput)
}

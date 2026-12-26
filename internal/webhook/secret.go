package webhook

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// SignatureHeader carries the HMAC-SHA256 of the exact request body,
	// prefixed with "sha256=".
	SignatureHeader = "X-Plimsoll-Signature-256"
	// TimestampHeader carries the Unix seconds used to sign a delivery.
	TimestampHeader = "X-Plimsoll-Timestamp"
	// TimestampedSignatureHeader carries the HMAC-SHA256 of
	// "<unix-timestamp>.<body>", which lets consumers reject old replays.
	TimestampedSignatureHeader = "X-Plimsoll-Signature-V1"
	// DefaultSignatureTolerance is how far a delivery timestamp may be from
	// the receiver's clock when checking a timestamped signature.
	DefaultSignatureTolerance = 5 * time.Minute
)

// SecretCodec encrypts webhook secrets at rest so delivery can use the
// original key while the database also retains a one-way hash.
type SecretCodec struct {
	aead cipher.AEAD
}

func NewSecretCodec(encodedKey string) (*SecretCodec, error) {
	key, err := base64.StdEncoding.DecodeString(encodedKey)
	if err != nil {
		return nil, fmt.Errorf("decode webhook encryption key: %w", err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("webhook encryption key must decode to 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create webhook encryption cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create webhook encryption AEAD: %w", err)
	}
	return &SecretCodec{aead: aead}, nil
}

func (c *SecretCodec) Encrypt(secret string) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate webhook secret nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, []byte(secret), nil), nil
}

func (c *SecretCodec) Decrypt(ciphertext []byte) (string, error) {
	if len(ciphertext) < c.aead.NonceSize() {
		return "", fmt.Errorf("webhook secret ciphertext is too short")
	}
	nonce := ciphertext[:c.aead.NonceSize()]
	secret, err := c.aead.Open(nil, nonce, ciphertext[c.aead.NonceSize():], nil)
	if err != nil {
		return "", fmt.Errorf("decrypt webhook secret: %w", err)
	}
	return string(secret), nil
}

func GenerateSecret() (string, error) {
	secret := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, secret); err != nil {
		return "", fmt.Errorf("generate webhook secret: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(secret), nil
}

func SecretHash(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// KeyID derives the stable identifier an endpoint is stored under from the API
// key (bearer token) that registered it. Only this fingerprint is stored, so a
// database dump cannot be replayed as an API key. One key therefore lists and
// deletes only its own endpoints.
func KeyID(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func VerifySecretHash(secret, expected string) bool {
	got := SecretHash(secret)
	return len(got) == len(expected) && subtle.ConstantTimeCompare([]byte(got), []byte(expected)) == 1
}

// Sign returns the documented header value for the exact payload bytes.
func Sign(payload []byte, secret string) string {
	mac := hmacSHA256([]byte(secret), payload)
	return "sha256=" + hex.EncodeToString(mac)
}

func hmacSHA256(key, message []byte) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write(message)
	return h.Sum(nil)
}

// SignTimestamped returns the signature for payload bound to at:
// "sha256=" followed by the hex HMAC-SHA256 of "<unix-seconds>.<payload>".
// Binding the timestamp prevents a captured delivery from being replayed after
// the receiver's tolerance window.
func SignTimestamped(payload []byte, secret string, at time.Time) string {
	ts := strconv.FormatInt(at.UTC().Unix(), 10)
	message := make([]byte, 0, len(ts)+1+len(payload))
	message = append(message, ts...)
	message = append(message, '.')
	message = append(message, payload...)
	return "sha256=" + hex.EncodeToString(hmacSHA256([]byte(secret), message))
}

// VerifySignature checks an X-Plimsoll-Signature-256 header value against
// payload and secret in constant time.
func VerifySignature(payload []byte, secret, header string) bool {
	want := Sign(payload, secret)
	return len(header) == len(want) && subtle.ConstantTimeCompare([]byte(header), []byte(want)) == 1
}

// VerifyTimestampedSignature checks a timestamped signature value against
// payload, secret, at and the receiver's clock. tolerance <= 0 uses
// DefaultSignatureTolerance.
func VerifyTimestampedSignature(payload []byte, secret string, at, now time.Time, header string, tolerance time.Duration) bool {
	if tolerance <= 0 {
		tolerance = DefaultSignatureTolerance
	}
	diff := now.Sub(at)
	if diff < 0 {
		diff = -diff
	}
	if diff > tolerance {
		return false
	}
	want := SignTimestamped(payload, secret, at)
	return len(header) == len(want) && subtle.ConstantTimeCompare([]byte(header), []byte(want)) == 1
}

// SetSignatureHeaders writes the body signature, timestamp and timestamped
// signature headers for one delivery.
func SetSignatureHeaders(req *http.Request, payload []byte, secret string, at time.Time) {
	timestamp := at.UTC().Truncate(time.Second)
	req.Header.Set(SignatureHeader, Sign(payload, secret))
	req.Header.Set(TimestampHeader, strconv.FormatInt(timestamp.Unix(), 10))
	req.Header.Set(TimestampedSignatureHeader, SignTimestamped(payload, secret, timestamp))
}

// ValidateURL accepts HTTPS destinations only. Destinations are explicitly
// configured by an authenticated administrator, and delivery uses a timeout
// with redirects disabled.
func ValidateURL(raw string) error {
	u, err := url.ParseRequestURI(raw)
	if err != nil {
		return fmt.Errorf("invalid webhook URL: %w", err)
	}
	if u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || strings.Contains(raw, "#") {
		return fmt.Errorf("webhook URL must be HTTPS and must not contain credentials or a fragment")
	}
	if strings.TrimSpace(raw) != raw {
		return fmt.Errorf("webhook URL must not contain surrounding whitespace")
	}
	return nil
}

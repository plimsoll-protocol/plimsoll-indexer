package webhook

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestVerifySignature(t *testing.T) {
	payload := []byte(`{"event":"test"}`)
	secret := "receiver-secret"
	header := Sign(payload, secret)
	if !strings.HasPrefix(header, "sha256=") {
		t.Fatalf("signature = %q, want sha256= prefix", header)
	}
	if !VerifySignature(payload, secret, header) {
		t.Fatal("valid signature was rejected")
	}
	if VerifySignature(payload, "other-secret", header) {
		t.Fatal("signature with the wrong secret was accepted")
	}
	if VerifySignature([]byte(`{"event":"tampered"}`), secret, header) {
		t.Fatal("signature for different bytes was accepted")
	}
	if VerifySignature(payload, secret, "") {
		t.Fatal("empty signature was accepted")
	}
}

func TestTimestampedSignatureVerification(t *testing.T) {
	payload := []byte(`{"event":"test"}`)
	secret := "receiver-secret"
	sentAt := time.Date(2026, 11, 24, 15, 0, 0, 0, time.UTC)
	header := SignTimestamped(payload, secret, sentAt)

	if !VerifyTimestampedSignature(payload, secret, sentAt, sentAt.Add(time.Minute), header, 0) {
		t.Fatal("fresh timestamped signature was rejected")
	}
	if VerifyTimestampedSignature(payload, secret, sentAt, sentAt.Add(DefaultSignatureTolerance+time.Second), header, 0) {
		t.Fatal("expired timestamped signature was accepted")
	}
	if VerifyTimestampedSignature(payload, secret, sentAt.Add(time.Second), sentAt, header, 0) {
		t.Fatal("signature was accepted for another timestamp")
	}
	if VerifyTimestampedSignature([]byte(`{"event":"tampered"}`), secret, sentAt, sentAt, header, 0) {
		t.Fatal("timestamped signature for different bytes was accepted")
	}
}

func TestSetSignatureHeaders(t *testing.T) {
	payload := []byte(`{"event":"test"}`)
	secret := "receiver-secret"
	at := time.Date(2026, 11, 24, 15, 0, 0, 500_000_000, time.UTC)
	req, err := http.NewRequest(http.MethodPost, "https://receiver.example/hook", nil)
	if err != nil {
		t.Fatal(err)
	}
	SetSignatureHeaders(req, payload, secret, at)

	if got := req.Header.Get(SignatureHeader); !VerifySignature(payload, secret, got) {
		t.Fatalf("%s = %q does not verify", SignatureHeader, got)
	}
	if got, want := req.Header.Get(TimestampHeader), strconv.FormatInt(at.Unix(), 10); got != want {
		t.Fatalf("%s = %q, want %q", TimestampHeader, got, want)
	}
	ts, err := strconv.ParseInt(req.Header.Get(TimestampHeader), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	signedAt := time.Unix(ts, 0).UTC()
	if got := req.Header.Get(TimestampedSignatureHeader); !VerifyTimestampedSignature(payload, secret, signedAt, at, got, 0) {
		t.Fatalf("%s = %q does not verify", TimestampedSignatureHeader, got)
	}
}

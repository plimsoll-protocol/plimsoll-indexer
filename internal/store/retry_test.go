package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRetryBackoffSchedule(t *testing.T) {
	p := RetryPolicy{Attempts: 5, BaseDelay: 100 * time.Millisecond, MaxDelay: 300 * time.Millisecond}
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 300 * time.Millisecond, 300 * time.Millisecond}
	for i, w := range want {
		if got := p.Delay(i + 1); got != w {
			t.Fatalf("Delay(%d) = %v, want %v", i+1, got, w)
		}
	}
}

func TestRetryPolicyNormalizeDefaults(t *testing.T) {
	p := RetryPolicy{}.Normalize()
	if p.Attempts != DefaultRetryAttempts || p.BaseDelay != DefaultRetryBaseDelay || p.MaxDelay != DefaultRetryMaxDelay {
		t.Fatalf("defaults = %+v", p)
	}
	p = RetryPolicy{Attempts: 3, BaseDelay: time.Second, MaxDelay: time.Millisecond}.Normalize()
	if p.MaxDelay != time.Second {
		t.Fatalf("MaxDelay below BaseDelay = %v, want %v", p.MaxDelay, time.Second)
	}
}

func TestRetrySucceedsAfterFailures(t *testing.T) {
	policy := RetryPolicy{Attempts: 4, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond}
	attempts := 0
	err := Retry(context.Background(), policy, func() error {
		attempts++
		if attempts < 3 {
			return errors.New("connection refused")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Retry: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRetryStopsOnNonRetryableError(t *testing.T) {
	policy := RetryPolicy{Attempts: 5, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}
	attempts := 0
	err := Retry(context.Background(), policy, func() error {
		attempts++
		return errors.New("syntax error at or near SELECT")
	})
	if err == nil {
		t.Fatal("Retry returned nil for a permanent error")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRetryGivesUpAfterAttempts(t *testing.T) {
	policy := RetryPolicy{Attempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond}
	attempts := 0
	err := Retry(context.Background(), policy, func() error {
		attempts++
		return errors.New("dial tcp: connection refused")
	})
	if err == nil {
		t.Fatal("Retry returned nil after the last attempt")
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRetryHonorsContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	policy := RetryPolicy{Attempts: 5, BaseDelay: time.Hour, MaxDelay: time.Hour}
	attempts := 0
	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := Retry(ctx, policy, func() error {
		attempts++
		return errors.New("connection refused")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Retry did not stop promptly on cancel: %v", elapsed)
	}
}

func TestIsRetryableError(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":                    {nil, false},
		"context canceled":       {context.Canceled, false},
		"connection exception":   {fmt.Errorf("query: %w", &pgconn.PgError{Code: "08006"}), true},
		"admin shutdown":         {&pgconn.PgError{Code: "57P01"}, true},
		"too many connections":   {&pgconn.PgError{Code: "53300"}, true},
		"constraint violation":   {&pgconn.PgError{Code: "23505"}, false},
		"syntax error":           {&pgconn.PgError{Code: "42601"}, false},
		"wrapped refused":        {fmt.Errorf("ping: dial tcp 127.0.0.1:1: %w", syscallErrConnRefused{}), true},
		"plain connection error": {errors.New("server closed the connection unexpectedly"), true},
		"unrelated error":        {errors.New("migrate schema: bad column"), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := IsRetryableError(tc.err); got != tc.want {
				t.Fatalf("IsRetryableError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type syscallErrConnRefused struct{}

func (syscallErrConnRefused) Error() string   { return "connect: connection refused" }
func (syscallErrConnRefused) Timeout() bool   { return false }
func (syscallErrConnRefused) Temporary() bool { return true }

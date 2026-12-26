package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Defaults used when a retry policy leaves a field unset.
const (
	DefaultRetryAttempts  = 5
	DefaultRetryBaseDelay = 200 * time.Millisecond
	DefaultRetryMaxDelay  = 5 * time.Second
)

// RetryPolicy bounds how connection failures are retried. Attempts is the
// total number of tries, including the first one. Delay starts at BaseDelay
// and doubles after each failed attempt, capped at MaxDelay.
type RetryPolicy struct {
	Attempts  int
	BaseDelay time.Duration
	MaxDelay  time.Duration
}

// Normalize fills zero or negative fields with the defaults.
func (p RetryPolicy) Normalize() RetryPolicy {
	if p.Attempts <= 0 {
		p.Attempts = DefaultRetryAttempts
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = DefaultRetryBaseDelay
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = DefaultRetryMaxDelay
	}
	if p.MaxDelay < p.BaseDelay {
		p.MaxDelay = p.BaseDelay
	}
	return p
}

// Delay returns the wait before attempt number attempt (1-based), so the wait
// after attempt 1 is BaseDelay, after attempt 2 it is 2*BaseDelay, and so on,
// never more than MaxDelay.
func (p RetryPolicy) Delay(attempt int) time.Duration {
	p = p.Normalize()
	if attempt < 1 {
		attempt = 1
	}
	delay := p.BaseDelay
	for i := 1; i < attempt; i++ {
		if delay >= p.MaxDelay/2 {
			return p.MaxDelay
		}
		delay *= 2
	}
	if delay > p.MaxDelay {
		return p.MaxDelay
	}
	return delay
}

// Retry calls fn until it succeeds, returns an error that is not a retryable
// connection failure, or exhausts Attempts. It waits with exponential backoff
// between tries and stops early when ctx is done.
func Retry(ctx context.Context, policy RetryPolicy, fn func() error) error {
	policy = policy.Normalize()
	var lastErr error
	for attempt := 1; attempt <= policy.Attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return err
		}
		lastErr = fn()
		if lastErr == nil {
			return nil
		}
		if !IsRetryableError(lastErr) || attempt == policy.Attempts {
			return lastErr
		}
		timer := time.NewTimer(policy.Delay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
		case <-timer.C:
		}
	}
	return lastErr
}

// IsRetryableError reports whether err is a temporary database or network
// failure worth retrying: a lost or refused connection, a server that is
// starting or shutting down, or too many connections. Context cancellation,
// query syntax errors and constraint violations are not retried.
func IsRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Class 08 is connection exception. 57P01..57P03 are admin shutdown,
		// crash shutdown and cannot connect now. 53300 is too many connections.
		switch {
		case strings.HasPrefix(pgErr.Code, "08"):
			return true
		case pgErr.Code == "57P01", pgErr.Code == "57P02", pgErr.Code == "57P03", pgErr.Code == "53300":
			return true
		default:
			return false
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"connection refused", "connection reset", "broken pipe", "server closed",
		"connection timed out", "i/o timeout", "no such host", "network is unreachable",
		"failed to connect", "closed pool", "connect: connection", "dial tcp",
		"unexpected eof", "cannot connect now",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

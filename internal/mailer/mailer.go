// Package mailer sends transactional email through SendGrid or Mailgun's HTTP
// APIs. It is what the daily anomaly summary is delivered with.
//
// Neither provider's SDK is used: each needs one authenticated POST, so the
// clients here are a few lines of net/http with a timeout on every request and
// a cap on how much of a response is read. The API key is sent only in the
// request's Authorization header and never appears in an error.
package mailer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/mail"
	"net/url"
	"strings"
	"time"
)

// Providers.
const (
	SendGrid = "sendgrid"
	Mailgun  = "mailgun"
)

const (
	// DefaultSendGridBaseURL is SendGrid's v3 API.
	DefaultSendGridBaseURL = "https://api.sendgrid.com"
	// DefaultMailgunBaseURL is Mailgun's US region; EU domains use
	// https://api.eu.mailgun.net.
	DefaultMailgunBaseURL = "https://api.mailgun.net"

	// requestTimeout bounds one send, connection to last byte.
	requestTimeout = 30 * time.Second
	// maxResponseBytes is how much of a provider's response is read. Both
	// answer a send with a few hundred bytes of JSON.
	maxResponseBytes = 64 << 10
	// maxErrorDetail is how much of an error response is quoted in an error.
	maxErrorDetail = 512
)

// Message is one email. Text is required; HTML is optional and, when set, is
// sent as the alternative part clients prefer.
type Message struct {
	From    string
	To      []string
	Subject string
	Text    string
	HTML    string
}

// Sender delivers a Message. Send returns the provider's message id, which may
// be empty when the provider does not return one.
type Sender interface {
	Send(ctx context.Context, m Message) (string, error)
	// Provider names the service, for logs and records.
	Provider() string
}

// Config selects and configures a provider.
type Config struct {
	Provider string
	APIKey   string
	// Domain is the Mailgun sending domain. SendGrid ignores it.
	Domain string
	// BaseURL overrides the provider's API origin, for Mailgun's EU region or
	// a test server. Empty uses the provider's default.
	BaseURL string
	// Client is the HTTP client to send with. Nil uses one with a 30-second
	// timeout.
	Client *http.Client
}

// New returns the Sender cfg describes.
func New(cfg Config) (Sender, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("mailer: API key is required")
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: requestTimeout}
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Provider)) {
	case SendGrid:
		base, err := baseURL(cfg.BaseURL, DefaultSendGridBaseURL)
		if err != nil {
			return nil, err
		}
		return &sendGrid{apiKey: cfg.APIKey, base: base, client: client}, nil
	case Mailgun:
		domain := strings.TrimSpace(cfg.Domain)
		if domain == "" || strings.ContainsAny(domain, "/?#@ ") {
			return nil, fmt.Errorf("mailer: Mailgun needs a sending domain, got %q", cfg.Domain)
		}
		base, err := baseURL(cfg.BaseURL, DefaultMailgunBaseURL)
		if err != nil {
			return nil, err
		}
		return &mailgun{apiKey: cfg.APIKey, domain: domain, base: base, client: client}, nil
	default:
		return nil, fmt.Errorf("mailer: unknown provider %q: want %s or %s", cfg.Provider, SendGrid, Mailgun)
	}
}

func baseURL(raw, fallback string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback, nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return "", fmt.Errorf("mailer: base URL %q must be an http(s) origin", raw)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("mailer: base URL %q must not carry credentials, a query or a fragment", raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// Validate checks that m can be sent: a parsable sender, at least one
// parsable recipient, a subject and a text body.
func (m Message) Validate() error {
	if _, err := mail.ParseAddress(m.From); err != nil {
		return fmt.Errorf("mailer: sender %q: %w", m.From, err)
	}
	if len(m.To) == 0 {
		return errors.New("mailer: no recipients")
	}
	for _, to := range m.To {
		if _, err := mail.ParseAddress(to); err != nil {
			return fmt.Errorf("mailer: recipient %q: %w", to, err)
		}
	}
	if strings.TrimSpace(m.Subject) == "" {
		return errors.New("mailer: subject is empty")
	}
	if strings.ContainsAny(m.Subject, "\r\n") {
		return errors.New("mailer: subject contains a line break")
	}
	if m.Text == "" {
		return errors.New("mailer: text body is empty")
	}
	return nil
}

// do sends req and returns the start of the response body for a 2xx status.
// Any other status is an error quoting the start of the body.
// do sends req, reads the (size-limited) response body and closes it, then
// returns the response headers and body. It returns the headers rather than the
// *http.Response so callers never hold an already-closed body open.
func do(client *http.Client, req *http.Request, provider string) (http.Header, []byte, error) {
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: send: %w", provider, redactURLError(err))
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, nil, fmt.Errorf("%s: read response: %w", provider, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		detail := strings.TrimSpace(string(body))
		if len(detail) > maxErrorDetail {
			detail = detail[:maxErrorDetail] + "…"
		}
		return nil, nil, fmt.Errorf("%s: %s: %s", provider, resp.Status, detail)
	}
	return resp.Header, body, nil
}

// redactURLError drops the request URL from a transport error. The URLs used
// here carry no credentials, but the error is stored and logged, and keeping
// it to the cause keeps it short.
func redactURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

func withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, requestTimeout)
}

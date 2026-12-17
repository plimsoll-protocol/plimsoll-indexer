package mailer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

const testKey = "SG.super-secret-key"

func message() Message {
	return Message{
		From:    "Plimsoll <alerts@plimsoll.example>",
		To:      []string{"ops@plimsoll.example", "Dana <dana@plimsoll.example>"},
		Subject: "[Plimsoll] 2 anomalies",
		Text:    "plain body",
		HTML:    "<p>html body</p>",
	}
}

func TestSendGridSendsOneMessageToEveryRecipient(t *testing.T) {
	var got sendGridRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3/mail/send" {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		if auth := r.Header.Get("Authorization"); auth != "Bearer "+testKey {
			t.Errorf("authorization %q", auth)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content type %q", ct)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Error(err)
		}
		w.Header().Set("X-Message-Id", "sg-123")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	s, err := New(Config{Provider: "SendGrid", APIKey: testKey, BaseURL: srv.URL + "/"})
	if err != nil {
		t.Fatal(err)
	}
	if s.Provider() != SendGrid {
		t.Errorf("provider %q", s.Provider())
	}
	id, err := s.Send(context.Background(), message())
	if err != nil {
		t.Fatal(err)
	}
	if id != "sg-123" {
		t.Errorf("id %q", id)
	}
	if got.From.Email != "alerts@plimsoll.example" || got.From.Name != "Plimsoll" {
		t.Errorf("from %+v", got.From)
	}
	if len(got.Personalizations) != 1 || len(got.Personalizations[0].To) != 2 ||
		got.Personalizations[0].To[1].Email != "dana@plimsoll.example" || got.Personalizations[0].To[1].Name != "Dana" {
		t.Errorf("personalizations %+v", got.Personalizations)
	}
	if got.Subject != "[Plimsoll] 2 anomalies" {
		t.Errorf("subject %q", got.Subject)
	}
	if len(got.Content) != 2 || got.Content[0].Type != "text/plain" || got.Content[0].Value != "plain body" ||
		got.Content[1].Type != "text/html" || got.Content[1].Value != "<p>html body</p>" {
		t.Errorf("content %+v", got.Content)
	}
}

func TestSendGridWithoutHTMLSendsTextOnly(t *testing.T) {
	var got sendGridRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	s, _ := New(Config{Provider: SendGrid, APIKey: testKey, BaseURL: srv.URL})
	m := message()
	m.HTML = ""
	if _, err := s.Send(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if len(got.Content) != 1 || got.Content[0].Type != "text/plain" {
		t.Errorf("content %+v", got.Content)
	}
}

func TestMailgunPostsAFormWithBasicAuth(t *testing.T) {
	var form url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v3/mg.plimsoll.example/messages" {
			t.Errorf("request %s %s", r.Method, r.URL.Path)
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "api" || pass != testKey {
			t.Errorf("basic auth %q %q %v", user, pass, ok)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		form = r.PostForm
		_, _ = io.WriteString(w, `{"id":"<20261217.1@mg.plimsoll.example>","message":"Queued. Thank you."}`)
	}))
	defer srv.Close()

	s, err := New(Config{Provider: Mailgun, APIKey: testKey, Domain: "mg.plimsoll.example", BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.Send(context.Background(), message())
	if err != nil {
		t.Fatal(err)
	}
	if id != "<20261217.1@mg.plimsoll.example>" {
		t.Errorf("id %q", id)
	}
	if form.Get("from") != "Plimsoll <alerts@plimsoll.example>" || form.Get("subject") != "[Plimsoll] 2 anomalies" ||
		form.Get("text") != "plain body" || form.Get("html") != "<p>html body</p>" {
		t.Errorf("form %v", form)
	}
	if to := form["to"]; len(to) != 2 || to[1] != "Dana <dana@plimsoll.example>" {
		t.Errorf("to %v", to)
	}
}

func TestProviderErrorsQuoteTheResponseButNotTheKey(t *testing.T) {
	long := strings.Repeat("x", 4*maxErrorDetail)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"errors":[{"message":"bad key"}]}`+long)
	}))
	defer srv.Close()
	for _, cfg := range []Config{
		{Provider: SendGrid, APIKey: testKey, BaseURL: srv.URL},
		{Provider: Mailgun, APIKey: testKey, Domain: "mg.example", BaseURL: srv.URL},
	} {
		s, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Send(context.Background(), message())
		if err == nil {
			t.Fatalf("%s: expected an error", cfg.Provider)
		}
		msg := err.Error()
		if !strings.Contains(msg, "401") || !strings.Contains(msg, "bad key") {
			t.Errorf("%s: error %q does not explain the failure", cfg.Provider, msg)
		}
		if strings.Contains(msg, testKey) {
			t.Errorf("%s: error leaks the API key", cfg.Provider)
		}
		if len(msg) > 2*maxErrorDetail {
			t.Errorf("%s: error is %d bytes; the response should be truncated", cfg.Provider, len(msg))
		}
	}
}

func TestSendHonoursTheContextDeadline(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	s, _ := New(Config{Provider: SendGrid, APIKey: testKey, BaseURL: srv.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := s.Send(ctx, message()); err == nil {
		t.Fatal("expected a timeout")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("send did not stop at the deadline")
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	cases := map[string]Config{
		"no key":              {Provider: SendGrid},
		"unknown provider":    {Provider: "postmark", APIKey: testKey},
		"mailgun no domain":   {Provider: Mailgun, APIKey: testKey},
		"mailgun bad domain":  {Provider: Mailgun, APIKey: testKey, Domain: "evil.example/x"},
		"base not a URL":      {Provider: SendGrid, APIKey: testKey, BaseURL: "api.sendgrid.com"},
		"base with userinfo":  {Provider: SendGrid, APIKey: testKey, BaseURL: "https://u:p@api.sendgrid.com"},
		"base with query":     {Provider: Mailgun, APIKey: testKey, Domain: "mg.example", BaseURL: "https://api.mailgun.net?x=1"},
		"base wrong protocol": {Provider: SendGrid, APIKey: testKey, BaseURL: "ftp://api.sendgrid.com"},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := New(cfg); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestDefaultsToTheProvidersAPI(t *testing.T) {
	s, err := New(Config{Provider: SendGrid, APIKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	if s.(*sendGrid).base != DefaultSendGridBaseURL {
		t.Errorf("sendgrid base %q", s.(*sendGrid).base)
	}
	g, err := New(Config{Provider: Mailgun, APIKey: testKey, Domain: "mg.example"})
	if err != nil {
		t.Fatal(err)
	}
	if g.(*mailgun).base != DefaultMailgunBaseURL {
		t.Errorf("mailgun base %q", g.(*mailgun).base)
	}
}

func TestMessageValidate(t *testing.T) {
	mutate := map[string]func(*Message){
		"bad sender":       func(m *Message) { m.From = "not an address" },
		"no recipients":    func(m *Message) { m.To = nil },
		"bad recipient":    func(m *Message) { m.To = []string{"ops@example", "nope"} },
		"empty subject":    func(m *Message) { m.Subject = " " },
		"header injection": func(m *Message) { m.Subject = "hi\r\nBcc: x@example" },
		"empty text":       func(m *Message) { m.Text = "" },
	}
	if err := message().Validate(); err != nil {
		t.Fatalf("valid message rejected: %v", err)
	}
	for name, f := range mutate {
		t.Run(name, func(t *testing.T) {
			m := message()
			f(&m)
			if err := m.Validate(); err == nil {
				t.Fatal("expected an error")
			}
			// An invalid message never reaches the provider.
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("invalid message was sent")
			}))
			defer srv.Close()
			s, _ := New(Config{Provider: SendGrid, APIKey: testKey, BaseURL: srv.URL})
			if _, err := s.Send(context.Background(), m); err == nil {
				t.Fatal("expected Send to refuse")
			}
		})
	}
}

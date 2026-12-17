package mailer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/mail"
	"net/url"
	"strings"
)

// sendGrid sends through SendGrid's v3 Mail Send API:
// POST /v3/mail/send with a bearer key and a JSON body. A send that SendGrid
// accepts answers 202 with the message id in X-Message-Id.
type sendGrid struct {
	apiKey string
	base   string
	client *http.Client
}

func (s *sendGrid) Provider() string { return SendGrid }

type sendGridAddress struct {
	Email string `json:"email"`
	Name  string `json:"name,omitempty"`
}

type sendGridContent struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

type sendGridPersonalization struct {
	To []sendGridAddress `json:"to"`
}

type sendGridRequest struct {
	Personalizations []sendGridPersonalization `json:"personalizations"`
	From             sendGridAddress           `json:"from"`
	Subject          string                    `json:"subject"`
	// SendGrid requires text/plain to come before text/html.
	Content []sendGridContent `json:"content"`
}

func (s *sendGrid) Send(ctx context.Context, m Message) (string, error) {
	if err := m.Validate(); err != nil {
		return "", err
	}
	from, _ := mail.ParseAddress(m.From)
	body := sendGridRequest{
		From:    sendGridAddress{Email: from.Address, Name: from.Name},
		Subject: m.Subject,
		Content: []sendGridContent{{Type: "text/plain", Value: m.Text}},
	}
	// One personalization addresses every recipient on one message, as To.
	var p sendGridPersonalization
	for _, to := range m.To {
		a, _ := mail.ParseAddress(to)
		p.To = append(p.To, sendGridAddress{Email: a.Address, Name: a.Name})
	}
	body.Personalizations = []sendGridPersonalization{p}
	if m.HTML != "" {
		body.Content = append(body.Content, sendGridContent{Type: "text/html", Value: m.HTML})
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("sendgrid: encode message: %w", err)
	}

	ctx, cancel := withTimeout(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.base+"/v3/mail/send", bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("sendgrid: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+s.apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, _, err := do(s.client, req, SendGrid)
	if err != nil {
		return "", err
	}
	return resp.Header.Get("X-Message-Id"), nil
}

// mailgun sends through Mailgun's Messages API:
// POST /v3/{domain}/messages with basic auth (user "api", password the key)
// and a form body. A send Mailgun accepts answers 200 with {"id": ...}.
type mailgun struct {
	apiKey string
	domain string
	base   string
	client *http.Client
}

func (g *mailgun) Provider() string { return Mailgun }

func (g *mailgun) Send(ctx context.Context, m Message) (string, error) {
	if err := m.Validate(); err != nil {
		return "", err
	}
	form := url.Values{}
	form.Set("from", m.From)
	for _, to := range m.To {
		form.Add("to", to)
	}
	form.Set("subject", m.Subject)
	form.Set("text", m.Text)
	if m.HTML != "" {
		form.Set("html", m.HTML)
	}

	ctx, cancel := withTimeout(ctx)
	defer cancel()
	endpoint := g.base + "/v3/" + url.PathEscape(g.domain) + "/messages"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("mailgun: build request: %w", err)
	}
	req.SetBasicAuth("api", g.apiKey)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	_, body, err := do(g.client, req, Mailgun)
	if err != nil {
		return "", err
	}
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("mailgun: decode response: %w", err)
	}
	return out.ID, nil
}

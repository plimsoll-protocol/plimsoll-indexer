package config

import (
	"errors"
	"fmt"
	"net/mail"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Daily anomaly summary email (worker.AnomalyEmail).
//
// The feature is off unless ANOMALY_EMAIL_PROVIDER is set. When it is, the
// rest of the configuration must be complete, or the indexer refuses to start
// rather than discovering at send time that the summary cannot go out.
const (
	AnomalyEmailProviderEnv  = "ANOMALY_EMAIL_PROVIDER"
	AnomalyEmailAPIKeyEnv    = "ANOMALY_EMAIL_API_KEY"      //nolint:gosec // G101: env var name, not a credential
	AnomalyEmailAPIKeyFile   = "ANOMALY_EMAIL_API_KEY_FILE" //nolint:gosec // G101: env var name, not a credential
	AnomalyEmailFromEnv      = "ANOMALY_EMAIL_FROM"
	AnomalyEmailToEnv        = "ANOMALY_EMAIL_TO"
	AnomalyEmailSendAtEnv    = "ANOMALY_EMAIL_SEND_AT"
	AnomalyEmailSendEmptyEnv = "ANOMALY_EMAIL_SEND_EMPTY"
	AnomalyEmailSubjectEnv   = "ANOMALY_EMAIL_SUBJECT_PREFIX"
	AnomalyEmailDomainEnv    = "ANOMALY_EMAIL_MAILGUN_DOMAIN"
	AnomalyEmailBaseURLEnv   = "ANOMALY_EMAIL_API_BASE_URL"
	AnomalySupplyDropBpsEnv  = "ANOMALY_SUPPLY_DROP_BPS"
	AnomalyCoverageMinBpsEnv = "ANOMALY_COVERAGE_MIN_BPS"
	AnomalyStaleSupplyEnv    = "ANOMALY_STALE_SUPPLY_AFTER"
)

// maxAnomalyRecipients keeps the summary an operator alert rather than a
// mailing list.
const maxAnomalyRecipients = 50

// AnomalyEmail configures the daily anomaly summary.
type AnomalyEmail struct {
	// Provider is "sendgrid" or "mailgun"; empty turns the summary off.
	Provider string
	// APIKey authenticates with the provider. It is never logged; String
	// leaves it out.
	APIKey string
	// MailgunDomain is the Mailgun sending domain.
	MailgunDomain string
	// BaseURL overrides the provider's API origin (Mailgun's EU region is
	// https://api.eu.mailgun.net). Empty uses the provider's default.
	BaseURL string
	From    string
	To      []string
	// SendAt is the time of day, in UTC, the summary goes out, as an offset
	// from midnight. Each summary covers the 24 hours before it.
	SendAt time.Duration
	// SendEmpty sends a summary on days with nothing to report, so silence
	// never has to be read as "all clear".
	SendEmpty     bool
	SubjectPrefix string
	// SupplyDropBps is how far, in basis points, a supply snapshot must fall
	// against the previous one to count as an anomaly.
	SupplyDropBps int64
	// CoverageMinBps is the coverage below which an asset is reported.
	CoverageMinBps uint32
	// StaleSupplyAfter is how old an asset's newest supply snapshot may be
	// before the asset is reported as stale.
	StaleSupplyAfter time.Duration
}

// Enabled reports whether the summary should be scheduled.
func (c AnomalyEmail) Enabled() bool { return c.Provider != "" }

// String describes the configuration for logs, without the API key.
func (c AnomalyEmail) String() string {
	if !c.Enabled() {
		return "anomaly email disabled"
	}
	return fmt.Sprintf("provider=%s from=%s recipients=%d send_at=%s UTC", c.Provider, c.From, len(c.To), formatClock(c.SendAt))
}

// LoadAnomalyEmail reads the anomaly email configuration from the environment.
func LoadAnomalyEmail() (AnomalyEmail, error) {
	return loadAnomalyEmail(os.Getenv, os.ReadFile)
}

func loadAnomalyEmail(getenv func(string) string, readFile func(string) ([]byte, error)) (AnomalyEmail, error) {
	c := AnomalyEmail{
		Provider:         strings.ToLower(strings.TrimSpace(getenv(AnomalyEmailProviderEnv))),
		SendAt:           8 * time.Hour,
		SendEmpty:        true,
		SubjectPrefix:    "[Plimsoll]",
		SupplyDropBps:    2000,
		CoverageMinBps:   10_000,
		StaleSupplyAfter: 24 * time.Hour,
	}
	if c.Provider == "" {
		return c, nil
	}
	var errs []error
	switch c.Provider {
	case "sendgrid":
	case "mailgun":
		c.MailgunDomain = strings.TrimSpace(getenv(AnomalyEmailDomainEnv))
		if c.MailgunDomain == "" {
			errs = append(errs, fmt.Errorf("%s is required when %s=mailgun", AnomalyEmailDomainEnv, AnomalyEmailProviderEnv))
		}
	default:
		errs = append(errs, fmt.Errorf("%s %q is not one of sendgrid, mailgun", AnomalyEmailProviderEnv, c.Provider))
	}

	key, err := secretFromEnvOrFile(getenv, readFile, AnomalyEmailAPIKeyEnv, AnomalyEmailAPIKeyFile)
	switch {
	case err != nil:
		errs = append(errs, err)
	case key == "":
		errs = append(errs, fmt.Errorf("%s or %s is required when %s is set", AnomalyEmailAPIKeyEnv, AnomalyEmailAPIKeyFile, AnomalyEmailProviderEnv))
	default:
		c.APIKey = key
	}

	c.BaseURL = strings.TrimSpace(getenv(AnomalyEmailBaseURLEnv))

	c.From = strings.TrimSpace(getenv(AnomalyEmailFromEnv))
	if c.From == "" {
		errs = append(errs, fmt.Errorf("%s is required when %s is set", AnomalyEmailFromEnv, AnomalyEmailProviderEnv))
	} else if _, err := mail.ParseAddress(c.From); err != nil {
		errs = append(errs, fmt.Errorf("%s %q is not an email address: %w", AnomalyEmailFromEnv, c.From, err))
	}

	if raw := getenv(AnomalyEmailToEnv); strings.TrimSpace(raw) == "" {
		errs = append(errs, fmt.Errorf("%s is required when %s is set", AnomalyEmailToEnv, AnomalyEmailProviderEnv))
	} else if list, err := mail.ParseAddressList(raw); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", AnomalyEmailToEnv, err))
	} else if len(list) > maxAnomalyRecipients {
		errs = append(errs, fmt.Errorf("%s lists %d recipients; at most %d are allowed", AnomalyEmailToEnv, len(list), maxAnomalyRecipients))
	} else {
		seen := map[string]bool{}
		for _, a := range list {
			if key := strings.ToLower(a.Address); !seen[key] {
				seen[key] = true
				c.To = append(c.To, a.String())
			}
		}
	}

	if raw := strings.TrimSpace(getenv(AnomalyEmailSendAtEnv)); raw != "" {
		at, err := parseClock(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", AnomalyEmailSendAtEnv, err))
		}
		c.SendAt = at
	}
	if raw := strings.TrimSpace(getenv(AnomalyEmailSendEmptyEnv)); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s %q is not a boolean", AnomalyEmailSendEmptyEnv, raw))
		}
		c.SendEmpty = b
	}
	if raw := getenv(AnomalyEmailSubjectEnv); raw != "" {
		if strings.ContainsAny(raw, "\r\n") {
			errs = append(errs, fmt.Errorf("%s must be one line", AnomalyEmailSubjectEnv))
		}
		c.SubjectPrefix = strings.TrimSpace(raw)
	}
	if raw := strings.TrimSpace(getenv(AnomalySupplyDropBpsEnv)); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 1 || n > 10_000 {
			errs = append(errs, fmt.Errorf("%s %q must be a whole number of basis points from 1 to 10000", AnomalySupplyDropBpsEnv, raw))
		}
		c.SupplyDropBps = n
	}
	if raw := strings.TrimSpace(getenv(AnomalyCoverageMinBpsEnv)); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("%s %q must be a positive whole number of basis points", AnomalyCoverageMinBpsEnv, raw))
		}
		c.CoverageMinBps = uint32(n)
	}
	if raw := strings.TrimSpace(getenv(AnomalyStaleSupplyEnv)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Hour {
			errs = append(errs, fmt.Errorf("%s %q must be a duration of at least 1h", AnomalyStaleSupplyEnv, raw))
		}
		c.StaleSupplyAfter = d
	}
	if len(errs) > 0 {
		return AnomalyEmail{}, errors.Join(errs...)
	}
	return c, nil
}

// secretFromEnvOrFile reads a secret from envName or, preferably, from the
// file named by fileEnv; setting both is an error. Trailing whitespace is
// trimmed, as secret files usually end in a newline. The value never appears
// in an error.
func secretFromEnvOrFile(getenv func(string) string, readFile func(string) ([]byte, error), envName, fileEnv string) (string, error) {
	value, path := getenv(envName), strings.TrimSpace(getenv(fileEnv))
	if value != "" && path != "" {
		return "", fmt.Errorf("%s and %s are both set; set only one", envName, fileEnv)
	}
	if path == "" {
		return strings.TrimSpace(value), nil
	}
	b, err := readFile(path)
	if err != nil {
		return "", fmt.Errorf("%s: %w", fileEnv, err)
	}
	return strings.TrimRightFunc(string(b), unicode.IsSpace), nil
}

// parseClock reads HH:MM, a time of day in UTC.
func parseClock(raw string) (time.Duration, error) {
	t, err := time.Parse("15:04", raw)
	if err != nil {
		return 0, fmt.Errorf("%q is not a time of day as HH:MM (UTC)", raw)
	}
	return time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute, nil
}

func formatClock(d time.Duration) string {
	return fmt.Sprintf("%02d:%02d", int(d/time.Hour), int(d%time.Hour/time.Minute))
}

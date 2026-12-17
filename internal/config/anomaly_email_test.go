package config

import (
	"errors"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func anomalyEnv(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func noFiles(string) ([]byte, error) { return nil, fs.ErrNotExist }

func validAnomalyVars() map[string]string {
	return map[string]string{
		AnomalyEmailProviderEnv: "SendGrid",
		AnomalyEmailAPIKeyEnv:   "SG.key",
		AnomalyEmailFromEnv:     "Plimsoll <alerts@plimsoll.example>",
		AnomalyEmailToEnv:       "ops@plimsoll.example, Dana <dana@plimsoll.example>, OPS@plimsoll.example",
	}
}

func TestAnomalyEmailIsOffByDefault(t *testing.T) {
	c, err := loadAnomalyEmail(anomalyEnv(nil), noFiles)
	if err != nil {
		t.Fatal(err)
	}
	if c.Enabled() {
		t.Fatal("enabled without a provider")
	}
	if c.String() != "anomaly email disabled" {
		t.Errorf("String() = %q", c.String())
	}
}

func TestAnomalyEmailDefaults(t *testing.T) {
	c, err := loadAnomalyEmail(anomalyEnv(validAnomalyVars()), noFiles)
	if err != nil {
		t.Fatal(err)
	}
	if !c.Enabled() || c.Provider != "sendgrid" || c.APIKey != "SG.key" {
		t.Errorf("%+v", c)
	}
	if got := strings.Join(c.To, "|"); got != `<ops@plimsoll.example>|"Dana" <dana@plimsoll.example>` {
		t.Errorf("recipients %q (duplicates differing in case should collapse)", got)
	}
	if c.SendAt != 8*time.Hour || !c.SendEmpty || c.SubjectPrefix != "[Plimsoll]" {
		t.Errorf("schedule defaults %+v", c)
	}
	if c.SupplyDropBps != 2000 || c.CoverageMinBps != 10_000 || c.StaleSupplyAfter != 24*time.Hour {
		t.Errorf("threshold defaults %+v", c)
	}
}

func TestAnomalyEmailOverrides(t *testing.T) {
	vars := validAnomalyVars()
	vars[AnomalyEmailProviderEnv] = "mailgun"
	vars[AnomalyEmailDomainEnv] = "mg.plimsoll.example"
	vars[AnomalyEmailBaseURLEnv] = "https://api.eu.mailgun.net"
	vars[AnomalyEmailSendAtEnv] = "06:30"
	vars[AnomalyEmailSendEmptyEnv] = "false"
	vars[AnomalyEmailSubjectEnv] = " [Plimsoll testnet] "
	vars[AnomalySupplyDropBpsEnv] = "500"
	vars[AnomalyCoverageMinBpsEnv] = "9500"
	vars[AnomalyStaleSupplyEnv] = "36h"
	c, err := loadAnomalyEmail(anomalyEnv(vars), noFiles)
	if err != nil {
		t.Fatal(err)
	}
	if c.MailgunDomain != "mg.plimsoll.example" || c.BaseURL != "https://api.eu.mailgun.net" {
		t.Errorf("mailgun %+v", c)
	}
	if c.SendAt != 6*time.Hour+30*time.Minute || c.SendEmpty || c.SubjectPrefix != "[Plimsoll testnet]" {
		t.Errorf("schedule %+v", c)
	}
	if c.SupplyDropBps != 500 || c.CoverageMinBps != 9500 || c.StaleSupplyAfter != 36*time.Hour {
		t.Errorf("thresholds %+v", c)
	}
	if s := c.String(); !strings.Contains(s, "send_at=06:30") || !strings.Contains(s, "recipients=2") {
		t.Errorf("String() = %q", s)
	}
}

func TestAnomalyEmailReadsTheKeyFromAFile(t *testing.T) {
	vars := validAnomalyVars()
	delete(vars, AnomalyEmailAPIKeyEnv)
	vars[AnomalyEmailAPIKeyFile] = "/run/secrets/sendgrid"
	read := func(path string) ([]byte, error) {
		if path != "/run/secrets/sendgrid" {
			return nil, fs.ErrNotExist
		}
		return []byte("SG.from-file\n"), nil
	}
	c, err := loadAnomalyEmail(anomalyEnv(vars), read)
	if err != nil {
		t.Fatal(err)
	}
	if c.APIKey != "SG.from-file" {
		t.Errorf("key %q", c.APIKey)
	}
}

func TestAnomalyEmailNeverLeaksTheKey(t *testing.T) {
	vars := validAnomalyVars()
	vars[AnomalyEmailAPIKeyEnv] = "SG.very-secret"
	c, err := loadAnomalyEmail(anomalyEnv(vars), noFiles)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(c.String(), "very-secret") {
		t.Fatal("String() includes the API key")
	}
	vars[AnomalyEmailFromEnv] = "broken"
	_, err = loadAnomalyEmail(anomalyEnv(vars), noFiles)
	if err == nil || strings.Contains(err.Error(), "very-secret") {
		t.Fatalf("error %v", err)
	}
}

func TestAnomalyEmailRejectsIncompleteConfig(t *testing.T) {
	cases := map[string]func(map[string]string){
		"unknown provider":    func(v map[string]string) { v[AnomalyEmailProviderEnv] = "postmark" },
		"mailgun no domain":   func(v map[string]string) { v[AnomalyEmailProviderEnv] = "mailgun" },
		"no key":              func(v map[string]string) { delete(v, AnomalyEmailAPIKeyEnv) },
		"key and key file":    func(v map[string]string) { v[AnomalyEmailAPIKeyFile] = "/run/secrets/k" },
		"no sender":           func(v map[string]string) { delete(v, AnomalyEmailFromEnv) },
		"bad sender":          func(v map[string]string) { v[AnomalyEmailFromEnv] = "alerts" },
		"no recipients":       func(v map[string]string) { v[AnomalyEmailToEnv] = " " },
		"bad recipient":       func(v map[string]string) { v[AnomalyEmailToEnv] = "ops@example, nope" },
		"send at not a time":  func(v map[string]string) { v[AnomalyEmailSendAtEnv] = "8am" },
		"send at out of day":  func(v map[string]string) { v[AnomalyEmailSendAtEnv] = "24:00" },
		"send empty not bool": func(v map[string]string) { v[AnomalyEmailSendEmptyEnv] = "sometimes" },
		"multi-line subject":  func(v map[string]string) { v[AnomalyEmailSubjectEnv] = "a\nBcc: x@example" },
		"drop bps zero":       func(v map[string]string) { v[AnomalySupplyDropBpsEnv] = "0" },
		"drop bps over 100%":  func(v map[string]string) { v[AnomalySupplyDropBpsEnv] = "10001" },
		"coverage bps bad":    func(v map[string]string) { v[AnomalyCoverageMinBpsEnv] = "-1" },
		"stale too short":     func(v map[string]string) { v[AnomalyStaleSupplyEnv] = "30m" },
		"too many recipients": func(v map[string]string) {
			var to []string
			for i := 0; i <= maxAnomalyRecipients; i++ {
				to = append(to, "ops"+strings.Repeat("x", i)+"@plimsoll.example")
			}
			v[AnomalyEmailToEnv] = strings.Join(to, ",")
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			vars := validAnomalyVars()
			mutate(vars)
			c, err := loadAnomalyEmail(anomalyEnv(vars), noFiles)
			if err == nil {
				t.Fatalf("accepted %+v", c)
			}
			if c.Enabled() {
				t.Fatal("a rejected configuration must not be enabled")
			}
		})
	}
}

func TestAnomalyEmailKeyFileErrors(t *testing.T) {
	vars := validAnomalyVars()
	delete(vars, AnomalyEmailAPIKeyEnv)
	vars[AnomalyEmailAPIKeyFile] = "/missing"
	_, err := loadAnomalyEmail(anomalyEnv(vars), noFiles)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("error %v", err)
	}
}

// TestEnvExampleDocumentsAnomalyEmailVariables keeps .env.example in step with
// the variables this file reads, as TestEnvExampleDocumentsLoadVariables does
// for config.go.
func TestEnvExampleDocumentsAnomalyEmailVariables(t *testing.T) {
	source, err := os.ReadFile("anomaly_email.go")
	if err != nil {
		t.Fatal(err)
	}
	example, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	names := regexp.MustCompile(`"(ANOMALY_[A-Z0-9_]+)"`).FindAllSubmatch(source, -1)
	if len(names) < 10 {
		t.Fatalf("found only %d variable names in anomaly_email.go", len(names))
	}
	for _, m := range names {
		if !regexp.MustCompile(`(?m)^` + string(m[1]) + `=`).Match(example) {
			t.Errorf(".env.example does not document %s", m[1])
		}
	}
}

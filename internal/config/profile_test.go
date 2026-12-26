package config

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestProfileDefaults(t *testing.T) {
	type settings struct {
		environment, logLevel string
		metrics, graphql      bool
		retention             int
	}
	for profile, want := range map[string]settings{
		// No profile keeps the defaults from before profiles existed.
		"":            {"development", "info", false, false, 365},
		"dev":         {"development", "debug", true, true, 30},
		"staging":     {"staging", "info", true, true, 90},
		"prod":        {"production", "info", true, false, 365},
		" Production": {"production", "info", true, false, 365},
	} {
		t.Run(profile, func(t *testing.T) {
			setBase(t)
			t.Setenv("CONFIG_PROFILE", profile)
			t.Setenv("NETWORK", "testnet")
			c, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			got := settings{c.Environment, c.LogLevel, c.MetricsEnabled, c.GraphQLEnabled, c.RetentionDays}
			if got != want {
				t.Errorf("got %+v, want %+v", got, want)
			}
			if c.LogLevelIngest != want.logLevel || LoadLogLevels().API != want.logLevel {
				t.Errorf("component log levels do not follow the profile: %q", c.LogLevelIngest)
			}
		})
	}
}

func TestEnvironmentOverridesTheProfile(t *testing.T) {
	setBase(t)
	for k, v := range map[string]string{
		"CONFIG_PROFILE": "dev", "LOG_LEVEL": "warn", "METRICS_ENABLED": "false",
		"ENABLE_GRAPHQL": "false", "RETENTION_DAYS": "0", "APP_ENV": "qa",
	} {
		t.Setenv(k, v)
	}
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.LogLevel != "warn" || c.MetricsEnabled || c.GraphQLEnabled || c.RetentionDays != 0 || c.Environment != "qa" {
		t.Errorf("the environment lost to the profile: %+v", c)
	}
}

func TestUnknownProfileIsAnError(t *testing.T) {
	setBase(t)
	t.Setenv("CONFIG_PROFILE", "qa")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), `CONFIG_PROFILE "qa" is not one of dev, prod, staging`) {
		t.Fatalf("err = %v", err)
	}
}

func TestProdProfileIsStrict(t *testing.T) {
	setBase(t)
	t.Setenv("CONFIG_PROFILE", "prod")
	t.Setenv("ENVIRONMENT", "development")
	_, err := Load()
	for _, want := range []string{"NETWORK must be set explicitly", "ENVIRONMENT must be production"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, want %q", err, want)
		}
	}
	// The same environment is fine elsewhere.
	t.Setenv("CONFIG_PROFILE", "staging")
	if _, err := Load(); err != nil {
		t.Errorf("staging: %v", err)
	}
}

func TestProdProfileIgnoresEnvLocal(t *testing.T) {
	setBase(t)
	t.Setenv("NETWORK", "testnet")
	t.Setenv("PORT", "8080")
	t.Chdir(t.TempDir())
	if err := os.WriteFile(envLocalPath, []byte("PORT=9999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ profile, port string }{{"prod", "8080"}, {"dev", "9999"}} {
		t.Setenv("CONFIG_PROFILE", tc.profile)
		c, err := Load()
		if err != nil {
			t.Fatal(err)
		}
		if c.Port != tc.port {
			t.Errorf("%s: PORT = %s, want %s", tc.profile, c.Port, tc.port)
		}
	}
}

// .env.example is copied to .env as it is. A value there would override every
// profile, so selecting one would appear to do nothing.
func TestEnvExampleLeavesProfileVariablesEmpty(t *testing.T) {
	example, err := os.ReadFile("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for name, p := range Profiles {
		for key := range p.Defaults {
			if !regexp.MustCompile(`(?m)^` + key + `=$`).Match(example) {
				t.Errorf("%s is set by profile %s but not empty in .env.example", key, name)
			}
		}
	}
}

package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
)

// Profile is a named set of defaults for one kind of deployment, selected with
// CONFIG_PROFILE (#372). A profile only fills in variables that are unset or
// empty, so the environment always wins. Without a profile the indexer uses
// its built-in defaults.
type Profile struct {
	Name string
	// Defaults maps a variable to its value under this profile.
	Defaults map[string]string
	// Strict profiles refuse settings that are safe to guess on a laptop but
	// not on a live deployment; see checkStrict.
	Strict bool
}

// The configuration profiles.
const (
	ProfileDev     = "dev"
	ProfileStaging = "staging"
	ProfileProd    = "prod"
)

// Profiles are selected with the CONFIG_PROFILE variable.
var Profiles = map[string]Profile{
	ProfileDev: {
		Name: ProfileDev,
		Defaults: map[string]string{
			"ENVIRONMENT":     "development",
			"LOG_LEVEL":       "debug",
			"METRICS_ENABLED": "true",
			"ENABLE_GRAPHQL":  "true",
			"RETENTION_DAYS":  "30",
		},
	},
	ProfileStaging: {
		Name: ProfileStaging,
		Defaults: map[string]string{
			"ENVIRONMENT":     "staging",
			"LOG_LEVEL":       "info",
			"METRICS_ENABLED": "true",
			"ENABLE_GRAPHQL":  "true",
			"RETENTION_DAYS":  "90",
		},
	},
	ProfileProd: {
		Name: ProfileProd,
		Defaults: map[string]string{
			"ENVIRONMENT":     "production",
			"LOG_LEVEL":       "info",
			"METRICS_ENABLED": "true",
			"ENABLE_GRAPHQL":  "false",
			"RETENTION_DAYS":  "365",
		},
		Strict: true,
	},
}

// profileAliases are the long names people reach for first.
var profileAliases = map[string]string{
	"development": ProfileDev,
	"stage":       ProfileStaging,
	"production":  ProfileProd,
}

// currentProfile returns the profile CONFIG_PROFILE names. Unset is the zero
// Profile, which has no defaults.
func currentProfile() (Profile, error) {
	raw := os.Getenv("CONFIG_PROFILE")
	name := strings.ToLower(strings.TrimSpace(raw))
	if name == "" {
		return Profile{}, nil
	}
	if full, ok := profileAliases[name]; ok {
		name = full
	}
	p, ok := Profiles[name]
	if !ok {
		return Profile{}, fmt.Errorf("CONFIG_PROFILE %q is not one of %s", raw,
			strings.Join(slices.Sorted(maps.Keys(Profiles)), ", "))
	}
	return p, nil
}

// envOr returns the environment's value for key, else the profile's, else def.
func (p Profile) envOr(key, def string) string {
	if v, ok := p.Defaults[key]; ok {
		def = v
	}
	return envOr(key, def)
}

// checkStrict reports the settings a strict profile does not accept.
func (p Profile) checkStrict(c Config) []error {
	if !p.Strict {
		return nil
	}
	var errs []error
	if os.Getenv("NETWORK") == "" {
		// The built-in default is testnet, which a live deployment must not
		// fall into because a variable was forgotten.
		errs = append(errs, fmt.Errorf("NETWORK must be set explicitly with CONFIG_PROFILE=%s", p.Name))
	}
	if !c.IsProduction() {
		errs = append(errs, errors.New("ENVIRONMENT must be production, or unset, with CONFIG_PROFILE="+p.Name))
	}
	return errs
}

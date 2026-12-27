// Package config loads indexer settings from environment variables.
package config

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/stellar/go-stellar-sdk/keypair"
	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/secrets"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

const (
	TestnetRPC        = "https://soroban-testnet.stellar.org"
	TestnetHorizon    = "https://horizon-testnet.stellar.org"
	TestnetPassphrase = "Test SDF Network ; September 2015"

	MainnetHorizon    = "https://horizon.stellar.org"
	MainnetPassphrase = "Public Global Stellar Network ; September 2015"

	StandaloneRPC        = "http://localhost:8000/rpc"
	StandaloneHorizon    = "http://localhost:8000"
	StandalonePassphrase = "Standalone Network ; February 2017"
)

// Preset is a named set of network defaults. Each field is only a default:
// STELLAR_RPC_URL, HORIZON_URL and STELLAR_NETWORK_PASSPHRASE override it.
type Preset struct {
	RPCURL     string
	HorizonURL string
	Passphrase string
}

// Presets are selected with the NETWORK variable. Mainnet has no RPC default
// because SDF does not run a public Soroban RPC for it: STELLAR_RPC_URL must
// be set to a provider's endpoint.
var Presets = map[string]Preset{
	"testnet":    {RPCURL: TestnetRPC, HorizonURL: TestnetHorizon, Passphrase: TestnetPassphrase},
	"mainnet":    {RPCURL: "", HorizonURL: MainnetHorizon, Passphrase: MainnetPassphrase},
	"standalone": {RPCURL: StandaloneRPC, HorizonURL: StandaloneHorizon, Passphrase: StandalonePassphrase},
}

type Config struct {
	// Profile is the CONFIG_PROFILE in effect, empty when none is selected.
	Profile string
	// Network is the preset name the defaults below came from.
	Network                string
	Networks               []string
	DatabaseURL            string
	DatabaseReadReplicaURL string
	// DatabasePassword overrides the password in DatabaseURL. ResolveSecrets
	// fills it from the backend secret named by DatabasePasswordName.
	DatabasePassword     string
	DatabasePasswordName string
	// DatabaseReadReplicaPassword overrides the replica URL password when a
	// separate replica password secret is configured.
	DatabaseReadReplicaPassword     string
	DatabaseReadReplicaPasswordName string
	// DatabasePoolMaxConns is the maximum number of connections in the pool.
	// Zero keeps the pgx default, max(4, NumCPU).
	DatabasePoolMaxConns int32
	// DatabasePoolMaxConnIdleTime is how long a connection may sit idle before
	// the pool closes it. Zero keeps the pgxpool default (30m).
	DatabasePoolMaxConnIdleTime time.Duration
	// DatabaseConnectRetries is how many times the service tries to connect to
	// Postgres at startup before giving up. The wait doubles between tries.
	DatabaseConnectRetries int
	// DatabaseRetryBaseDelay is the wait before the second connection attempt.
	DatabaseRetryBaseDelay time.Duration
	// DatabaseRetryMaxDelay caps the exponential wait between attempts.
	DatabaseRetryMaxDelay time.Duration
	// DatabaseAutoMigrate applies pending schema migrations when the service
	// starts. Disable it when migrations are applied by a separate step.
	DatabaseAutoMigrate bool
	// APIKeyAuthEnabled protects the premium endpoints with an X-Api-Key header.
	APIKeyAuthEnabled bool
	Port              string
	// GRPCPort is the port the gRPC read API listens on. "0" disables it.
	GRPCPort string
	// RPCURL is the primary Soroban RPC endpoint, RPCURLs[0].
	RPCURL string
	// RPCURLs is every Soroban RPC endpoint the indexer uses: the primary one
	// followed by the others, without duplicates. Ingestion fails over along
	// this list, and the drift monitor compares the endpoints with each other.
	RPCURLs []string
	// MaxRPCDriftLedgers is how far the RPC endpoints may differ before the
	// drift monitor logs a warning.
	MaxRPCDriftLedgers uint32
	// RPCFailoverCooldown is how long a failed RPC endpoint is skipped before
	// failover tries it again. Zero disables the cooldown.
	RPCFailoverCooldown time.Duration
	// MaxRequestBodyBytes caps the size of an API request body. Requests
	// larger than this answer 413. Zero disables the limit.
	MaxRequestBodyBytes int64
	// QueryCacheTTL is the default in-memory cache lifetime for GET API
	// responses. Zero disables the default; per-endpoint TTLs still apply.
	QueryCacheTTL time.Duration
	// QueryCacheTTLs maps an API route pattern (such as /v1/stats) to its
	// cache lifetime. A zero value disables caching for that route.
	QueryCacheTTLs map[string]time.Duration
	// HTTP API rate limiting. PerIP and PerKey are requests allowed per
	// Window; zero disables that bucket. Enabled defaults to true.
	RateLimitEnabled bool
	RateLimitPerIP   int
	RateLimitPerKey  int
	RateLimitWindow  time.Duration
	HorizonURL       string
	// HorizonCheckURL is a second, independent Horizon the poster compares the
	// supply against before signing it on chain. One Horizon is one point of
	// trust for the only figure this indexer asserts itself. Empty disables the
	// comparison.
	HorizonCheckURL    string
	NetworkPassphrase  string
	CoverageLedgerID   string
	ReporterRegistryID string
	StartLedger        uint32
	IngestWorkers      int
	// IngestBatchSize is the maximum number of events requested per getEvents
	// page. Lower values reduce memory and transaction time per page; higher
	// values increase ingestion throughput.
	IngestBatchSize int
	// SecretsProvider selects where named credentials are read from: env, ssm
	// or gcp.
	SecretsProvider string
	PosterSecret    string
	// PosterSecretName is the backend key holding the poster secret. Empty
	// keeps the value from the environment.
	PosterSecretName string
	// WebhookAdminToken protects webhook administration. It is shared by
	// issuer TOML change subscriptions and coverage alerts.
	WebhookAdminToken string
	WebhookAPIKeys    []string
	// WebhookEncryptionKey encrypts the per-subscription secrets of issuer
	// TOML change webhooks at rest; WebhookSigningSecret keys the HMAC-SHA256
	// signature on coverage alert deliveries. Each enables its own feature and
	// needs WebhookAdminToken.
	WebhookEncryptionKey string
	WebhookSigningSecret string
	WebhookInterval      time.Duration
	// SlackWebhookURL and DiscordWebhookURL receive coverage drop alerts.
	SlackWebhookURL    string
	DiscordWebhookURL  string
	CoverageGapLedgers uint32
	IngestInterval     time.Duration
	PostInterval       time.Duration
	// MaterializedViewRefreshInterval periodically rebuilds latest_coverage
	// outside the event write path. Zero disables scheduled refreshes.
	MaterializedViewRefreshInterval time.Duration
	// ReconcileInterval is how often contract state is read back to repair
	// what event ingestion missed. Each pass is a handful of simulations per
	// asset, so it can be infrequent.
	ReconcileInterval time.Duration
	// VacuumInterval and AnalyzeInterval are how often the worker runs a
	// database VACUUM and ANALYZE. Zero turns each pass off.
	VacuumInterval  time.Duration
	AnalyzeInterval time.Duration
	RepostAfter     time.Duration
	TomlInterval    time.Duration
	CORSOrigins     []string
	LogLevel        string
	LogLevelAPI     string
	LogLevelWorker  string
	LogLevelIngest  string
	// Environment is "production" or "development". Production turns off
	// GraphQL introspection, which otherwise exposes the whole schema.
	Environment string
	// RetentionDays is how long snapshots, reports and breakdowns are kept.
	// Zero keeps them forever.
	RetentionDays        int
	ArchiveRetentionDays int
	MultiNetwork         bool
	TestnetRPCURL        string
	TestnetPassphrase    string
	TestnetCoverageID    string
	TestnetRegistryID    string
	MainnetRPCURL        string
	MainnetPassphrase    string
	MainnetCoverageID    string
	MainnetRegistryID    string
	// LogRotationMaxMB is the maximum size in megabytes before log rotation occurs.
	LogRotationMaxMB int
	// LogRotationMaxBackups is the maximum number of old log files to retain.
	LogRotationMaxBackups int
	// LogRotationMaxAge is the maximum number of days to retain old log files.
	LogRotationMaxAge int
	// LogRotationCompress determines if rotated log files should be compressed.
	LogRotationCompress bool
	// GraphQLEnabled mounts /graphql. It is off by default.
	GraphQLEnabled bool
	MetricsEnabled bool
	// KeepAwakeURL is requested every KeepAwakeInterval so a host that sleeps
	// idle services (Render's free tier) keeps this one, and its poster, up.
	KeepAwakeURL      string
	KeepAwakeInterval time.Duration
	ShutdownTimeout   time.Duration

	// ReporterInterval is how often the registry contract is polled on its own
	// cursor. It is deliberately shorter than IngestInterval so a reporter
	// registration reaches /v1/reporters within about one ledger (roughly 5s)
	// instead of waiting for the next reconcile pass.
	ReporterInterval time.Duration

	// ReorgMaxDepth is how many ledgers ingestion may roll back on its own when
	// RPC serves a different chain than the one indexed. Zero turns the check
	// off.
	ReorgMaxDepth uint32
	// ReorgCheckInterval is how often the chain is checked while no events
	// arrive.
	ReorgCheckInterval time.Duration

	// RedisURL enables the optional Redis cache for hot coverage reads. Empty
	// keeps the cache off. RedisCacheTTL bounds how long an entry lives before
	// it is read from Postgres again; writes also invalidate it.
	RedisURL      string
	RedisCacheTTL time.Duration

	// EventFilter selects the event types ingestion indexes. Its zero value is
	// all of them.
	EventFilter soroban.EventFilter

	// HTTPKeepAlive is how long an idle connection to Horizon or Soroban RPC
	// is kept open for reuse. Both are called several times a tick, so
	// connection reuse avoids a TLS handshake per call.
	HTTPKeepAlive time.Duration

	// MaxFeeStroops is the absolute ceiling the invoker will sign per
	// transaction. Zero means no ceiling.
	MaxFeeStroops int64
	// InclusionFee is the per-operation base fee bid in stroops. Zero means
	// MinBaseFee (100 stroops).
	InclusionFee int64
	// ResourceFeeMarginPct is the percentage added to the simulated resource
	// fee as headroom. Zero means no margin.
	ResourceFeeMarginPct int64
	// PosterLowBalanceStroops is the XLM balance (in stroops) below which the
	// poster logs a warning on every tick. Zero disables the check.
	PosterLowBalanceStroops int64
	// DecimalCheckEnabled warns when a new supply snapshot differs from the
	// previous on-chain one by more than six orders of magnitude, which is the
	// shape of a decimal-point mistake rather than a real supply change.
	DecimalCheckEnabled bool
	// ReporterStaleThreshold is how old a reporter's latest report may be
	// before ingestion logs a warning. Zero disables the check.
	ReporterStaleThreshold time.Duration

	// Reporter score decay (#267). A reporter's score stays full until
	// ReporterScoreGrace has passed since their last report, then drops by
	// ReporterScoreDecayPerDay for each full day dark.
	ReporterScoreInterval    time.Duration
	ReporterScoreGrace       time.Duration
	ReporterScoreDecayPerDay int64

	// Event dead-letter retry policy (#306).
	EventDLQInterval    time.Duration
	EventDLQMaxAttempts int
	EventDLQRetryBase   time.Duration

	// Database query timeouts, selected by query type. The read and write
	// timeouts apply to all normal queries based on their SQL statement;
	// migrations and connection pings have their own limits.
	DBQueryTimeout     time.Duration
	DBReadTimeout      time.Duration
	DBWriteTimeout     time.Duration
	DBMigrationTimeout time.Duration
	DBPingTimeout      time.Duration

	// PosterMaxBatch is how many asset snapshots one supply post may carry
	// through the coverage ledger's post_supply_many (#275). 0 or 1 posts
	// each asset in its own transaction, which is the default and the only
	// behaviour a ledger without that entry point supports. A refused batch
	// falls back to individual posts, so raising this cannot lose a snapshot.
	PosterMaxBatch int64

	// Backup is where and how often the database is backed up.
	Backup Backup
	// Pushgateway is where the one-off subcommands push their metrics.
	Pushgateway Pushgateway
}

// Backup configures database backups to S3-compatible storage.
type Backup struct {
	// Bucket is where backups are stored. Empty disables them.
	Bucket string
	// Endpoint is the URL of a service other than AWS S3, such as MinIO,
	// Cloudflare R2 or Backblaze B2. Empty means AWS.
	Endpoint string
	Region   string
	// Prefix goes in front of every object name, so a bucket can be shared.
	Prefix string
	// PathStyle puts the bucket in the URL's path instead of its host name.
	PathStyle bool
	// AccessKeyID and SecretAccessKey are the credentials. Both empty leaves
	// them to the AWS SDK: environment, shared config or instance role.
	AccessKeyID     string
	SecretAccessKey string
	Interval        time.Duration
	// Keep is how many backups are kept. Zero keeps all of them.
	Keep int
}

// Enabled reports whether backups are configured.
func (b Backup) Enabled() bool { return b.Bucket != "" }

// Pushgateway is a Prometheus Pushgateway. An empty URL disables pushing.
type Pushgateway struct {
	URL      string
	Username string
	Password string
}

// Field is one environment variable's entry in a Report.
type Field struct {
	Name     string
	Type     string // expected type, suffixed with "(required)" when required
	Value    string // current effective value; "<unset>" or "<redacted>" if hidden
	Secret   bool   // whether the real value is withheld from Value
	Required bool
	Err      error // nil when the value is valid
}

// Report is the outcome of validating every environment variable the indexer
// reads. It is built without any I/O, so startup can print it before opening
// the database or listening on a port.
type Report struct {
	Fields []Field
	errs   []error
}

// OK reports whether every variable is valid.
func (r Report) OK() bool { return len(r.errs) == 0 }

// Err joins every validation error. It is nil when all variables are valid.
func (r Report) Err() error { return errors.Join(r.errs...) }

// Table renders the report as a four-column table: variable, expected type,
// current value and error. Secret values are shown as "<redacted>".
func (r Report) Table() string {
	header := []string{"VARIABLE", "EXPECTED", "VALUE", "ERROR"}
	rows := make([][]string, 0, len(r.Fields)+1)
	rows = append(rows, header)
	for _, f := range r.Fields {
		message := ""
		if f.Err != nil {
			message = f.Err.Error()
		}
		rows = append(rows, []string{f.Name, f.Type, f.Value, message})
	}

	widths := make([]int, len(header))
	for _, row := range rows {
		for i, cell := range row {
			if n := len([]rune(cell)); n > widths[i] {
				widths[i] = n
			}
		}
	}

	var b strings.Builder
	write := func(cells []string) {
		for i, cell := range cells {
			b.WriteString(cell)
			if i < len(cells)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]-len([]rune(cell))+2))
			}
		}
		b.WriteByte('\n')
	}
	write(header)
	rule := make([]string, len(header))
	for i := range rule {
		rule[i] = strings.Repeat("-", widths[i])
	}
	write(rule)
	for _, row := range rows[1:] {
		write(row)
	}
	return b.String()
}

// add records a variable in the report and returns its index, which fail and
// mark take.
func (r *Report) add(name, typ, value string, required, secret bool) int {
	display := value
	switch {
	case value == "":
		display = "<unset>"
	case secret:
		display = "<redacted>"
	}
	if required {
		typ += " (required)"
	}
	r.Fields = append(r.Fields, Field{
		Name:     name,
		Type:     typ,
		Value:    truncate(display, 48),
		Secret:   secret,
		Required: required,
	})
	return len(r.Fields) - 1
}

// fail records err against field i and adds it to the report's error.
func (r *Report) fail(i int, err error) {
	r.Fields[i].Err = err
	r.errs = append(r.errs, err)
}

// mark records err against field i without adding it to the report's error.
// Used when one problem concerns several variables and the error message names
// them all.
func (r *Report) mark(i int, err error) { r.Fields[i].Err = err }

// Load reads and validates the environment. Missing required values are
// reported together.
func Load() (Config, error) {
	c, report := Validate()
	return c, report.Err()
}

// Validate reads the environment and checks every variable the indexer reads.
// Apart from the local .env.local overlay (skipped when GO_ENV=production or
// CONFIG_PROFILE=prod) and
// SUPPLY_POSTER_SECRET_FILE it performs no I/O, so callers can inspect and
// print the Report before touching the database or network. The returned Config
// holds every value that could be parsed, even when the report contains errors.
func Validate() (Config, Report) {
	var rep Report
	if err := loadEnvLocal(); err != nil {
		rep.fail(rep.add(envLocalPath, "KEY=VALUE file", "", false, false), err)
	}

	profile, profileErr := currentProfile()
	profileField := rep.add("CONFIG_PROFILE", "enum: dev | staging | prod", os.Getenv("CONFIG_PROFILE"), false, false)
	if profileErr != nil {
		rep.fail(profileField, profileErr)
	}

	rawNetwork := envOr("NETWORK", "testnet")
	var networks []string
	for _, n := range strings.Split(rawNetwork, ",") {
		n = strings.TrimSpace(strings.ToLower(n))
		if n != "" {
			networks = append(networks, n)
		}
	}
	if len(networks) == 0 {
		networks = []string{"testnet"}
	}
	primaryNetwork := networks[0]
	preset, knownNetwork := Presets[primaryNetwork]
	if !knownNetwork {
		preset = Presets["testnet"]
	}
	posterSecret, posterSecretErr := loadPosterSecret()
	levels := LoadLogLevels()

	c := Config{
		Profile:                         profile.Name,
		Network:                         primaryNetwork,
		Networks:                        networks,
		DatabaseURL:                     os.Getenv("DATABASE_URL"),
		DatabaseReadReplicaURL:          os.Getenv("DATABASE_READ_REPLICA_URL"),
		DatabasePasswordName:            strings.TrimSpace(os.Getenv("DATABASE_PASSWORD_SECRET_NAME")),
		DatabaseReadReplicaPasswordName: strings.TrimSpace(os.Getenv("DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME")),
		Port:                            envOr("PORT", "8080"),
		GRPCPort:                        envOr("GRPC_PORT", "50051"),
		HorizonURL:                      strings.TrimRight(envOr("HORIZON_URL", preset.HorizonURL), "/"),
		HorizonCheckURL:                 strings.TrimRight(os.Getenv("HORIZON_CHECK_URL"), "/"),
		NetworkPassphrase:               envOr("STELLAR_NETWORK_PASSPHRASE", preset.Passphrase),
		CoverageLedgerID:                os.Getenv("COVERAGE_LEDGER_ID"),
		ReporterRegistryID:              os.Getenv("REPORTER_REGISTRY_ID"),
		SecretsProvider:                 strings.ToLower(strings.TrimSpace(envOr("SECRETS_PROVIDER", secrets.Env))),
		PosterSecret:                    posterSecret,
		PosterSecretName:                strings.TrimSpace(os.Getenv("SUPPLY_POSTER_SECRET_NAME")),
		WebhookAdminToken:               os.Getenv("WEBHOOK_ADMIN_TOKEN"),
		WebhookEncryptionKey:            os.Getenv("WEBHOOK_ENCRYPTION_KEY"),
		WebhookSigningSecret:            os.Getenv("WEBHOOK_SIGNING_SECRET"),
		SlackWebhookURL:                 os.Getenv("SLACK_WEBHOOK_URL"),
		DiscordWebhookURL:               os.Getenv("DISCORD_WEBHOOK_URL"),
		LogLevel:                        strings.ToLower(levels.Default),
		LogLevelAPI:                     levels.API,
		LogLevelWorker:                  levels.Worker,
		LogLevelIngest:                  levels.Ingest,
		Environment:                     strings.ToLower(envOr("ENVIRONMENT", envOr("APP_ENV", profile.envOr("ENVIRONMENT", "development")))),
		KeepAwakeURL:                    keepAwakeURL(os.Getenv("KEEP_AWAKE_URL"), os.Getenv("RENDER_EXTERNAL_URL")),
		RedisURL:                        strings.TrimSpace(os.Getenv("REDIS_URL")),
	}

	var i int
	useI := func(idx int) { i = idx }
	useI(rep.add("NETWORK", "comma-separated enum: testnet | mainnet | standalone", rawNetwork, false, false))
	for _, n := range c.Networks {
		if _, ok := Presets[n]; !ok {
			rep.fail(i, fmt.Errorf("NETWORK %q is not one of testnet, mainnet, standalone", n))
		}
	}
	for _, err := range profile.checkStrict(c) {
		rep.fail(profileField, err)
	}

	i = rep.add("DATABASE_URL", "Postgres URL", c.DatabaseURL, true, true)
	if c.DatabaseURL == "" {
		rep.fail(i, errors.New("DATABASE_URL is required"))
	}
	i = rep.add("DATABASE_READ_REPLICA_URL", "optional Postgres URL; empty keeps API reads on primary", c.DatabaseReadReplicaURL, false, true)
	if c.DatabaseReadReplicaURL != "" {
		if err := validatePostgresURL(c.DatabaseReadReplicaURL); err != nil {
			rep.fail(i, fmt.Errorf("DATABASE_READ_REPLICA_URL: %w", err))
		}
	}
	i = rep.add("DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME", "string; defaults to DATABASE_PASSWORD_SECRET_NAME", c.DatabaseReadReplicaPasswordName, false, false)
	if c.DatabaseReadReplicaPasswordName != "" && c.DatabaseReadReplicaURL == "" {
		rep.fail(i, errors.New("requires DATABASE_READ_REPLICA_URL"))
	}

	i = rep.add("PORT", "port (1-65535)", c.Port, false, false)
	if n, err := strconv.Atoi(c.Port); err != nil || n < 1 || n > 65535 {
		rep.fail(i, fmt.Errorf("PORT %q is not a port number between 1 and 65535", c.Port))
	}

	i = rep.add("GRPC_PORT", "port (1-65535) or 0 to disable", c.GRPCPort, false, false)
	if c.GRPCPort != "0" {
		if n, err := strconv.Atoi(c.GRPCPort); err != nil || n < 1 || n > 65535 {
			rep.fail(i, fmt.Errorf("GRPC_PORT %q is not a port number between 1 and 65535 (or 0 to disable)", c.GRPCPort))
		}
	}

	i = rep.add("REDIS_URL", "redis:// or rediss:// URL; empty disables", c.RedisURL, false, true)
	if c.RedisURL != "" {
		if err := validateRedisURL(c.RedisURL); err != nil {
			rep.fail(i, fmt.Errorf("REDIS_URL: %w", err))
		}
	}

	c.loadRPCEndpoints(&rep, preset)

	gapLedgersValue := envOr("COVERAGE_GAP_LEDGERS", "100")
	i = rep.add("COVERAGE_GAP_LEDGERS", "positive uint32", gapLedgersValue, false, false)
	gapLedgers, err := strconv.ParseUint(gapLedgersValue, 10, 32)
	if err != nil || gapLedgers == 0 {
		rep.fail(i, fmt.Errorf("COVERAGE_GAP_LEDGERS %q must be a positive uint32", gapLedgersValue))
	} else {
		c.CoverageGapLedgers = uint32(gapLedgers)
	}

	i = rep.add("HORIZON_URL", "URL", c.HorizonURL, false, false)
	if c.HorizonURL == "" {
		rep.fail(i, errors.New("HORIZON_URL is required"))
	} else if err := validateURL(c.HorizonURL); err != nil {
		rep.fail(i, fmt.Errorf("HORIZON_URL: %w", err))
	}

	i = rep.add("HORIZON_CHECK_URL", "URL; empty disables the cross-check", c.HorizonCheckURL, false, false)
	if c.HorizonCheckURL != "" {
		if err := validateURL(c.HorizonCheckURL); err != nil {
			rep.fail(i, fmt.Errorf("HORIZON_CHECK_URL: %w", err))
		}
	}

	i = rep.add("STELLAR_NETWORK_PASSPHRASE", "string", c.NetworkPassphrase, false, false)
	if c.NetworkPassphrase == "" {
		rep.fail(i, errors.New("STELLAR_NETWORK_PASSPHRASE is required"))
	}

	for _, contract := range []struct{ name, value string }{
		{"COVERAGE_LEDGER_ID", c.CoverageLedgerID},
		{"REPORTER_REGISTRY_ID", c.ReporterRegistryID},
	} {
		i = rep.add(contract.name, "contract ID", contract.value, true, false)
		if contract.value == "" {
			rep.fail(i, fmt.Errorf("%s is required", contract.name))
		} else if !strkey.IsValidContractAddress(contract.value) {
			rep.fail(i, fmt.Errorf("%s %q is not a contract address (must start with C)", contract.name, contract.value))
		}
	}

	startValue := envOr("START_LEDGER", "0")
	i = rep.add("START_LEDGER", "uint32", startValue, false, false)
	start, err := strconv.ParseUint(startValue, 10, 32)
	if err != nil {
		rep.fail(i, fmt.Errorf("START_LEDGER %q is not a uint32", startValue))
	} else {
		c.StartLedger = uint32(start)
	}

	workersValue := envOr("INGEST_WORKERS", "2")
	i = rep.add("INGEST_WORKERS", "positive integer", workersValue, false, false)
	workers, err := strconv.Atoi(workersValue)
	if err != nil || workers < 1 {
		rep.fail(i, errors.New("INGEST_WORKERS must be a positive integer"))
	} else {
		c.IngestWorkers = workers
	}

	depthValue := envOr("REORG_MAX_DEPTH", "720")
	i = rep.add("REORG_MAX_DEPTH", "uint32; 0 disables the check", depthValue, false, false)
	depth, err := strconv.ParseUint(depthValue, 10, 32)
	if err != nil {
		rep.fail(i, fmt.Errorf("REORG_MAX_DEPTH %q is not a uint32", depthValue))
	} else {
		c.ReorgMaxDepth = uint32(depth)
	}

	batchValue := envOr("INGEST_BATCH_SIZE", "200")
	i = rep.add("INGEST_BATCH_SIZE", "positive integer", batchValue, false, false)
	batch, err := strconv.Atoi(batchValue)
	if err != nil || batch < 1 {
		rep.fail(i, errors.New("INGEST_BATCH_SIZE must be a positive integer"))
	} else {
		c.IngestBatchSize = batch
	}

	i = rep.add("INGEST_EVENT_TYPES", "comma-separated event types; empty for all", os.Getenv("INGEST_EVENT_TYPES"), false, false)
	if c.EventFilter, err = LoadEventFilter(); err != nil {
		rep.fail(i, err)
	} else if (c.PosterSecret != "" || c.PosterSecretName != "") && !c.EventFilter.Allows(soroban.EventSupplyPosted) {
		// The poster skips a supply it can see was posted; blind to its own
		// posts it would submit a transaction on every tick.
		rep.fail(i, errors.New("INGEST_EVENT_TYPES must include supply_posted on an instance that posts supply"))
	}

	i = rep.add("SECRETS_PROVIDER", "enum: env | ssm | gcp", c.SecretsProvider, false, false)
	switch c.SecretsProvider {
	case secrets.Env, secrets.SSM, secrets.GCP:
	default:
		rep.fail(i, fmt.Errorf("SECRETS_PROVIDER %q is not one of env, ssm, gcp", c.SecretsProvider))
	}
	rep.add("SUPPLY_POSTER_SECRET_NAME", "string", c.PosterSecretName, false, false)
	rep.add("DATABASE_PASSWORD_SECRET_NAME", "string", c.DatabasePasswordName, false, false)

	i = rep.add("SUPPLY_POSTER_SECRET", "Stellar secret seed", c.PosterSecret, false, true)
	fileIdx := rep.add("SUPPLY_POSTER_SECRET_FILE", "path", os.Getenv("SUPPLY_POSTER_SECRET_FILE"), false, false)
	if posterSecretErr != nil {
		rep.fail(fileIdx, posterSecretErr)
	} else if c.PosterSecret != "" && c.PosterSecretName == "" {
		// With SUPPLY_POSTER_SECRET_NAME set this value is ignored, so it is
		// only worth refusing when it is the one that will sign.
		if _, err := keypair.ParseFull(c.PosterSecret); err != nil {
			rep.fail(i, errors.New("SUPPLY_POSTER_SECRET is not a valid secret seed"))
		}
	}

	c.loadWebhooks(&rep)
	c.loadDurations(&rep)
	c.loadDBTimeouts(&rep)
	c.loadRateLimits(&rep)
	c.loadRequestLimits(&rep)
	c.loadQueryCache(&rep)
	c.loadBackup(&rep)
	c.loadPushgateway(&rep)

	i = rep.add("KEEP_AWAKE_URL", `URL or "none"`, c.KeepAwakeURL, false, false)
	if c.KeepAwakeURL != "" {
		if err := validateURL(c.KeepAwakeURL); err != nil {
			rep.fail(i, fmt.Errorf("KEEP_AWAKE_URL: %w", err))
		}
	}

	int64s := []struct {
		name string
		dst  *int64
	}{
		{"MAX_FEE_STROOPS", &c.MaxFeeStroops},
		{"INCLUSION_FEE", &c.InclusionFee},
		{"RESOURCE_FEE_MARGIN_PCT", &c.ResourceFeeMarginPct},
		{"POSTER_LOW_BALANCE_STROOPS", &c.PosterLowBalanceStroops},
		{"POSTER_MAX_BATCH", &c.PosterMaxBatch},
	}
	for _, f := range int64s {
		value := os.Getenv(f.name)
		i := rep.add(f.name, "non-negative int64", value, false, false)
		if value == "" {
			continue
		}
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 {
			rep.fail(i, fmt.Errorf("%s %q is not a non-negative int64", f.name, value))
			continue
		}
		*f.dst = n
	}

	reporterDecayValue := envOr("REPORTER_SCORE_DECAY_PER_DAY", "100")
	i = rep.add("REPORTER_SCORE_DECAY_PER_DAY", "non-negative int64", reporterDecayValue, false, false)
	reporterDecay, err := strconv.ParseInt(reporterDecayValue, 10, 64)
	if err != nil || reporterDecay < 0 {
		rep.fail(i, fmt.Errorf("REPORTER_SCORE_DECAY_PER_DAY %q is not a non-negative int64", reporterDecayValue))
	} else {
		c.ReporterScoreDecayPerDay = reporterDecay
	}

	dlqAttemptsValue := envOr("EVENT_DLQ_MAX_ATTEMPTS", "5")
	i = rep.add("EVENT_DLQ_MAX_ATTEMPTS", "positive integer", dlqAttemptsValue, false, false)
	dlqAttempts, err := strconv.Atoi(dlqAttemptsValue)
	if err != nil || dlqAttempts < 1 {
		rep.fail(i, fmt.Errorf("EVENT_DLQ_MAX_ATTEMPTS must be a positive integer, got %q", dlqAttemptsValue))
	} else {
		c.EventDLQMaxAttempts = dlqAttempts
	}

	retentionValue := profile.envOr("RETENTION_DAYS", "365")
	i = rep.add("RETENTION_DAYS", "non-negative integer", retentionValue, false, false)
	retention, err := strconv.Atoi(retentionValue)
	if err != nil || retention < 0 {
		rep.fail(i, fmt.Errorf("RETENTION_DAYS must be a non-negative integer, got %q", retentionValue))
	} else {
		c.RetentionDays = retention
	}

	poolMaxValue := envOr("DATABASE_POOL_MAX_CONNS", "0")
	i = rep.add("DATABASE_POOL_MAX_CONNS", "non-negative integer; 0 uses the pool default", poolMaxValue, false, false)
	poolMax, err := strconv.ParseInt(poolMaxValue, 10, 32)
	if err != nil || poolMax < 0 {
		rep.fail(i, fmt.Errorf("DATABASE_POOL_MAX_CONNS %q is not a non-negative integer", poolMaxValue))
	} else {
		c.DatabasePoolMaxConns = int32(poolMax)
	}

	idleValue := envOr("DATABASE_POOL_MAX_CONN_IDLE_TIME", "30m")
	i = rep.add("DATABASE_POOL_MAX_CONN_IDLE_TIME", "duration; 0 keeps the pool default", idleValue, false, false)
	idle, err := time.ParseDuration(idleValue)
	if err != nil || idle < 0 {
		rep.fail(i, fmt.Errorf("DATABASE_POOL_MAX_CONN_IDLE_TIME %q is not a non-negative duration (e.g. 30m, 1h)", idleValue))
	} else {
		c.DatabasePoolMaxConnIdleTime = idle
	}

	retriesValue := envOr("DATABASE_CONNECT_RETRIES", "5")
	i = rep.add("DATABASE_CONNECT_RETRIES", "non-negative integer", retriesValue, false, false)
	retries, err := strconv.Atoi(retriesValue)
	if err != nil || retries < 0 {
		rep.fail(i, fmt.Errorf("DATABASE_CONNECT_RETRIES must be a non-negative integer, got %q", retriesValue))
	} else {
		c.DatabaseConnectRetries = retries
	}

	retryBaseValue := envOr("DATABASE_RETRY_BASE_DELAY", "200ms")
	i = rep.add("DATABASE_RETRY_BASE_DELAY", "non-negative duration", retryBaseValue, false, false)
	retryBase, err := time.ParseDuration(retryBaseValue)
	if err != nil || retryBase < 0 {
		rep.fail(i, fmt.Errorf("DATABASE_RETRY_BASE_DELAY %q is not a non-negative duration (e.g. 200ms, 1s)", retryBaseValue))
	} else {
		c.DatabaseRetryBaseDelay = retryBase
	}

	retryMaxValue := envOr("DATABASE_RETRY_MAX_DELAY", "5s")
	i = rep.add("DATABASE_RETRY_MAX_DELAY", "non-negative duration", retryMaxValue, false, false)
	retryMax, err := time.ParseDuration(retryMaxValue)
	if err != nil || retryMax < 0 {
		rep.fail(i, fmt.Errorf("DATABASE_RETRY_MAX_DELAY %q is not a non-negative duration (e.g. 5s, 30s)", retryMaxValue))
	} else {
		c.DatabaseRetryMaxDelay = retryMax
	}

	archiveRetentionValue := envOr("ARCHIVE_RETENTION_DAYS", "0")
	i = rep.add("ARCHIVE_RETENTION_DAYS", "non-negative integer", archiveRetentionValue, false, false)
	archiveRetention, err := strconv.Atoi(archiveRetentionValue)
	if err != nil || archiveRetention < 0 {
		rep.fail(i, fmt.Errorf("ARCHIVE_RETENTION_DAYS must be a non-negative integer, got %q", archiveRetentionValue))
	} else {
		c.ArchiveRetentionDays = archiveRetention
	}
	bools := []struct {
		name string
		def  bool
		dst  *bool
	}{
		{"DECIMAL_CHECK_ENABLED", true, &c.DecimalCheckEnabled},
		{"METRICS_ENABLED", false, &c.MetricsEnabled},
		{"ENABLE_GRAPHQL", false, &c.GraphQLEnabled},
		{"DATABASE_AUTO_MIGRATE", true, &c.DatabaseAutoMigrate},
		{"API_KEY_AUTH_ENABLED", false, &c.APIKeyAuthEnabled},
	}
	for _, f := range bools {
		value := profile.envOr(f.name, strconv.FormatBool(f.def))
		i := rep.add(f.name, "boolean", value, false, false)
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			rep.fail(i, fmt.Errorf("%s: %w", f.name, err))
			continue
		}
		*f.dst = enabled
	}
	_ = rep.add("ENVIRONMENT", "string", c.Environment, false, false)

	corsValue := envOr("CORS_ORIGINS", "*")
	i = rep.add("CORS_ORIGINS", "comma-separated origins or *", corsValue, false, false)
	seenOrigins := make(map[string]bool)
	for _, origin := range strings.Split(corsValue, ",") {
		origin = strings.TrimSpace(origin)
		if origin == "" {
			continue
		}
		if origin != "*" {
			normalized, err := normalizeOrigin(origin)
			if err != nil {
				rep.fail(i, fmt.Errorf("CORS_ORIGINS entry %q is not \"*\" or an http(s) origin: %w", origin, err))
				continue
			}
			origin = normalized
		}
		if seenOrigins[origin] {
			continue
		}
		seenOrigins[origin] = true
		c.CORSOrigins = append(c.CORSOrigins, origin)
	}
	if len(c.CORSOrigins) == 0 {
		rep.fail(i, errors.New("CORS_ORIGINS has no origins"))
	}

	i = rep.add("LOG_LEVEL", "enum: debug | info | warn | error", c.LogLevel, false, false)
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		rep.fail(i, fmt.Errorf("LOG_LEVEL %q is not one of debug, info, warn, error", c.LogLevel))
	}

	return c, rep
}

// loadRPCEndpoints fills RPCURL and RPCURLs. RPC_URLS, when set, is the whole
// list in failover order; otherwise the list starts with the single configured
// endpoint (STELLAR_RPC_URL, RPC_URL or the network preset). STELLAR_RPC_URLS
// adds further endpoints to either.
func (c *Config) loadRPCEndpoints(rep *Report, preset Preset) {
	add := func(u string) {
		if u = strings.TrimSpace(u); u != "" && !slices.Contains(c.RPCURLs, u) {
			c.RPCURLs = append(c.RPCURLs, u)
		}
	}
	list := os.Getenv("RPC_URLS")
	for _, u := range strings.Split(list, ",") {
		add(u)
	}
	if len(c.RPCURLs) == 0 {
		add(envOr("STELLAR_RPC_URL", envOr("RPC_URL", preset.RPCURL)))
	}
	if len(c.RPCURLs) > 0 {
		c.RPCURL = c.RPCURLs[0]
	}

	i := rep.add("STELLAR_RPC_URL", "URL", c.RPCURL, false, false)
	if c.RPCURL == "" {
		rep.fail(i, fmt.Errorf("STELLAR_RPC_URL is required for NETWORK=%s", c.Network))
	} else if err := validateURL(c.RPCURL); err != nil {
		rep.fail(i, fmt.Errorf("STELLAR_RPC_URL: %w", err))
	}
	i = rep.add("RPC_URLS", "comma-separated URLs", list, false, false)
	for n, u := range c.RPCURLs {
		if n == 0 {
			continue // Reported as STELLAR_RPC_URL above.
		}
		if err := validateURL(u); err != nil {
			rep.fail(i, fmt.Errorf("RPC_URLS: %q: %w", u, err))
		}
	}

	extra := os.Getenv("STELLAR_RPC_URLS")
	i = rep.add("STELLAR_RPC_URLS", "comma-separated URLs", extra, false, false)
	for _, u := range strings.Split(extra, ",") {
		if u = strings.TrimSpace(u); u == "" {
			continue
		}
		if err := validateURL(u); err != nil {
			rep.fail(i, fmt.Errorf("STELLAR_RPC_URLS: %q: %w", u, err))
			continue
		}
		add(u)
	}

	driftValue := envOr("MAX_RPC_DRIFT_LEDGERS", "10")
	i = rep.add("MAX_RPC_DRIFT_LEDGERS", "uint32", driftValue, false, false)
	drift, err := strconv.ParseUint(driftValue, 10, 32)
	if err != nil {
		rep.fail(i, fmt.Errorf("MAX_RPC_DRIFT_LEDGERS %q is not a uint32", driftValue))
		return
	}
	c.MaxRPCDriftLedgers = uint32(drift)
}

// loadWebhooks checks that the webhook variables form a usable combination: an
// admin token with at least one feature key, and no feature key without it.
func (c *Config) loadWebhooks(rep *Report) {
	adminIdx := rep.add("WEBHOOK_ADMIN_TOKEN", "string", c.WebhookAdminToken, false, true)
	keyIdx := rep.add("WEBHOOK_ENCRYPTION_KEY", "base64-encoded 32-byte key", c.WebhookEncryptionKey, false, true)
	signingIdx := rep.add("WEBHOOK_SIGNING_SECRET", "string", c.WebhookSigningSecret, false, true)
	if c.WebhookAdminToken == "" {
		if c.WebhookEncryptionKey != "" {
			err := errors.New("WEBHOOK_ADMIN_TOKEN and WEBHOOK_ENCRYPTION_KEY must be configured together")
			rep.fail(adminIdx, err)
			rep.mark(keyIdx, err)
		}
		if c.WebhookSigningSecret != "" {
			err := errors.New("WEBHOOK_ADMIN_TOKEN and WEBHOOK_SIGNING_SECRET must be configured together")
			rep.fail(adminIdx, err)
			rep.mark(signingIdx, err)
		}
	} else if c.WebhookEncryptionKey == "" && c.WebhookSigningSecret == "" {
		rep.fail(adminIdx, errors.New("WEBHOOK_ADMIN_TOKEN is set but neither WEBHOOK_ENCRYPTION_KEY nor WEBHOOK_SIGNING_SECRET is configured"))
	}
	if c.WebhookEncryptionKey != "" {
		key, err := base64.StdEncoding.DecodeString(c.WebhookEncryptionKey)
		if err != nil || len(key) != 32 {
			rep.fail(keyIdx, errors.New("WEBHOOK_ENCRYPTION_KEY must be base64-encoded 32-byte key"))
		}
	}

	rawKeys := os.Getenv("WEBHOOK_API_KEYS")
	i := rep.add("WEBHOOK_API_KEYS", "comma-separated keys", rawKeys, false, true)
	if rawKeys == "" {
		return
	}
	keys, err := parseWebhookAPIKeys(rawKeys, c.WebhookAdminToken)
	if err != nil {
		rep.fail(i, err)
		return
	}
	c.WebhookAPIKeys = keys
	if c.WebhookAdminToken == "" || c.WebhookEncryptionKey == "" {
		rep.fail(i, errors.New("WEBHOOK_API_KEYS requires WEBHOOK_ADMIN_TOKEN and WEBHOOK_ENCRYPTION_KEY"))
	}
}

// loadBackup reads the BACKUP_* variables. BACKUP_INTERVAL is read with the
// other durations.
func (c *Config) loadBackup(rep *Report) {
	b := &c.Backup
	b.Bucket = strings.TrimSpace(os.Getenv("BACKUP_S3_BUCKET"))
	rep.add("BACKUP_S3_BUCKET", "string; empty disables backups", b.Bucket, false, false)

	b.Endpoint = strings.TrimRight(os.Getenv("BACKUP_S3_ENDPOINT"), "/")
	i := rep.add("BACKUP_S3_ENDPOINT", "URL; empty means AWS S3", b.Endpoint, false, false)
	if b.Endpoint != "" {
		if err := validateURL(b.Endpoint); err != nil {
			rep.fail(i, fmt.Errorf("BACKUP_S3_ENDPOINT: %w", err))
		}
	}

	b.Region = envOr("BACKUP_S3_REGION", "us-east-1")
	rep.add("BACKUP_S3_REGION", "string", b.Region, false, false)
	b.Prefix = os.Getenv("BACKUP_S3_PREFIX")
	rep.add("BACKUP_S3_PREFIX", "string", b.Prefix, false, false)

	pathStyle := envOr("BACKUP_S3_PATH_STYLE", "false")
	i = rep.add("BACKUP_S3_PATH_STYLE", "boolean", pathStyle, false, false)
	enabled, err := strconv.ParseBool(pathStyle)
	if err != nil {
		rep.fail(i, fmt.Errorf("BACKUP_S3_PATH_STYLE: %w", err))
	}
	b.PathStyle = enabled

	b.AccessKeyID = os.Getenv("BACKUP_S3_ACCESS_KEY_ID")
	b.SecretAccessKey = os.Getenv("BACKUP_S3_SECRET_ACCESS_KEY")
	i = rep.add("BACKUP_S3_ACCESS_KEY_ID", "string", b.AccessKeyID, false, true)
	secretIdx := rep.add("BACKUP_S3_SECRET_ACCESS_KEY", "string", b.SecretAccessKey, false, true)
	if (b.AccessKeyID == "") != (b.SecretAccessKey == "") {
		err := errors.New("BACKUP_S3_ACCESS_KEY_ID and BACKUP_S3_SECRET_ACCESS_KEY must be configured together")
		rep.fail(i, err)
		rep.mark(secretIdx, err)
	}

	keep := envOr("BACKUP_KEEP", "7")
	i = rep.add("BACKUP_KEEP", "non-negative integer", keep, false, false)
	n, err := strconv.Atoi(keep)
	if err != nil || n < 0 {
		rep.fail(i, fmt.Errorf("BACKUP_KEEP must be a non-negative integer, got %q", keep))
		return
	}
	b.Keep = n
}

func (c *Config) loadPushgateway(rep *Report) {
	p, err := LoadPushgateway()
	c.Pushgateway = p
	// A URL with credentials in it is an error, and must not be printed.
	i := rep.add("PUSHGATEWAY_URL", "URL; empty disables pushing", p.URL, false, strings.Contains(p.URL, "@"))
	rep.add("PUSHGATEWAY_USERNAME", "string", p.Username, false, false)
	rep.add("PUSHGATEWAY_PASSWORD", "string", p.Password, false, true)
	if err != nil {
		rep.fail(i, err)
	}
}

// LoadPushgateway reads the PUSHGATEWAY_* variables alone, for subcommands that
// run without the rest of the configuration.
func LoadPushgateway() (Pushgateway, error) {
	p := Pushgateway{
		URL:      strings.TrimRight(strings.TrimSpace(os.Getenv("PUSHGATEWAY_URL")), "/"),
		Username: os.Getenv("PUSHGATEWAY_USERNAME"),
		Password: os.Getenv("PUSHGATEWAY_PASSWORD"),
	}
	if p.URL == "" {
		return p, nil
	}
	// Errors about the URL are logged, so it must not carry the password. The
	// parse error is dropped because it quotes the URL.
	u, err := url.Parse(p.URL)
	if err != nil {
		return p, errors.New("PUSHGATEWAY_URL is not a valid URL")
	}
	if u.User != nil {
		return p, errors.New("PUSHGATEWAY_URL must not contain credentials; use PUSHGATEWAY_USERNAME and PUSHGATEWAY_PASSWORD")
	}
	if err := validateURL(p.URL); err != nil {
		return p, fmt.Errorf("PUSHGATEWAY_URL: %w", err)
	}
	return p, nil
}

// minInterval is the floor for intervals whose tick hits an external service
// (RPC, Horizon, or an HTTP endpoint).
const minInterval = time.Second

func (c *Config) loadDurations(rep *Report) {
	durations := []struct {
		name string
		def  string
		dst  *time.Duration
		// external intervals are held to minInterval.
		external bool
		// zeroDisables accepts 0, which turns the check off.
		zeroDisables bool
	}{
		{name: "INGEST_INTERVAL", def: "10s", dst: &c.IngestInterval, external: true},
		{name: "POST_INTERVAL", def: "15m", dst: &c.PostInterval, external: true},
		{name: "MATERIALIZED_VIEW_REFRESH_INTERVAL", def: "0", dst: &c.MaterializedViewRefreshInterval, zeroDisables: true},
		{name: "RECONCILE_INTERVAL", def: "15m", dst: &c.ReconcileInterval, external: true, zeroDisables: true},
		{name: "VACUUM_INTERVAL", def: "0s", dst: &c.VacuumInterval, external: true, zeroDisables: true},
		{name: "ANALYZE_INTERVAL", def: "0s", dst: &c.AnalyzeInterval, external: true, zeroDisables: true},
		{name: "REPOST_AFTER", def: "6h", dst: &c.RepostAfter},
		{name: "TOML_INTERVAL", def: "6h", dst: &c.TomlInterval, external: true},
		{name: "WEBHOOK_INTERVAL", def: "1m", dst: &c.WebhookInterval},
		{name: "KEEP_AWAKE_INTERVAL", def: "10m", dst: &c.KeepAwakeInterval, external: true},
		{name: "REPORTER_INTERVAL", def: "5s", dst: &c.ReporterInterval},
		{name: "REORG_CHECK_INTERVAL", def: "1m", dst: &c.ReorgCheckInterval, external: true},
		{name: "HTTP_KEEPALIVE_TIMEOUT", def: "90s", dst: &c.HTTPKeepAlive},
		{name: "REPORTER_STALE_THRESHOLD", def: "720h", dst: &c.ReporterStaleThreshold, zeroDisables: true},
		{name: "REPORTER_SCORE_INTERVAL", def: "1h", dst: &c.ReporterScoreInterval},
		{name: "REPORTER_SCORE_GRACE", def: "720h", dst: &c.ReporterScoreGrace, zeroDisables: true},
		{name: "EVENT_DLQ_INTERVAL", def: "1m", dst: &c.EventDLQInterval},
		{name: "EVENT_DLQ_RETRY_BASE", def: "30s", dst: &c.EventDLQRetryBase},
		{name: "BACKUP_INTERVAL", def: "24h", dst: &c.Backup.Interval, external: true},
		{name: "RPC_FAILOVER_COOLDOWN", def: "30s", dst: &c.RPCFailoverCooldown, zeroDisables: true},
		{name: "REDIS_CACHE_TTL", def: "30s", dst: &c.RedisCacheTTL},
		{name: "SHUTDOWN_TIMEOUT", def: "30s", dst: &c.ShutdownTimeout},
	}
	for _, d := range durations {
		value := envOr(d.name, d.def)
		i := rep.add(d.name, "duration", value, false, false)
		v, err := time.ParseDuration(value)
		switch {
		case err != nil:
			rep.fail(i, fmt.Errorf("%s %q is not a duration (e.g. 10s, 15m, 6h)", d.name, value))
		case d.zeroDisables && v < 0:
			rep.fail(i, fmt.Errorf("%s must not be negative, got %s", d.name, v))
		case !d.zeroDisables && v <= 0:
			// time.NewTicker panics on these.
			rep.fail(i, fmt.Errorf("%s must be positive, got %s", d.name, v))
		case d.zeroDisables && v == 0:
			// Zero turns the check off and bypasses the external floor.
			*d.dst = 0
		case d.external && v < minInterval:
			rep.fail(i, fmt.Errorf("%s must be at least %s, got %s", d.name, minInterval, v))
		default:
			*d.dst = v
		}
	}
}

// loadDBTimeouts reads the per-query-type database timeouts. DB_READ_TIMEOUT,
// DB_WRITE_TIMEOUT and DB_MIGRATION_TIMEOUT are the documented names;
// DB_QUERY_TIMEOUT_* aliases are accepted as well so deployments can use the
// more explicit form.
func (c *Config) loadDBTimeouts(rep *Report) {
	load := func(names []string, def string) time.Duration {
		name, value := names[0], os.Getenv(names[0])
		if value == "" {
			for _, alias := range names[1:] {
				if v := os.Getenv(alias); v != "" {
					name, value = alias, v
					break
				}
			}
		}
		if value == "" {
			value = def
		}
		i := rep.add(name, "positive duration", value, false, false)
		v, err := time.ParseDuration(value)
		if err != nil {
			rep.fail(i, fmt.Errorf("%s %q is not a duration (e.g. 500ms, 10s, 30s)", name, value))
			return 0
		}
		if v <= 0 {
			rep.fail(i, fmt.Errorf("%s must be positive, got %s", name, v))
			return 0
		}
		return v
	}

	base := load([]string{"DB_QUERY_TIMEOUT"}, "30s")
	if base <= 0 {
		base = 30 * time.Second
	}
	c.DBQueryTimeout = base
	def := base.String()
	c.DBReadTimeout = load([]string{"DB_READ_TIMEOUT", "DB_QUERY_TIMEOUT_READ"}, def)
	c.DBWriteTimeout = load([]string{"DB_WRITE_TIMEOUT", "DB_QUERY_TIMEOUT_WRITE"}, def)
	c.DBMigrationTimeout = load([]string{"DB_MIGRATION_TIMEOUT", "DB_QUERY_TIMEOUT_MIGRATION"}, "5m")
	c.DBPingTimeout = load([]string{"DB_PING_TIMEOUT"}, "5s")
}

// loadRequestLimits reads the API request body size limit.
func (c *Config) loadRequestLimits(rep *Report) {
	value := envOr("MAX_REQUEST_BODY_BYTES", "1048576")
	i := rep.add("MAX_REQUEST_BODY_BYTES", "non-negative integer; 0 disables the limit", value, false, false)
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 {
		rep.fail(i, fmt.Errorf("MAX_REQUEST_BODY_BYTES %q must be a non-negative integer", value))
		return
	}
	c.MaxRequestBodyBytes = n
}

// loadQueryCache reads the per-endpoint query result cache settings. TTLS is
// a comma-separated list of route-pattern=duration pairs, for example
// "/v1/stats=60s,/v1/assets=15s". Route patterns are the OpenAPI route patterns
// the API serves (routes.go).
func (c *Config) loadQueryCache(rep *Report) {
	ttlValue := envOr("QUERY_CACHE_TTL", "30s")
	i := rep.add("QUERY_CACHE_TTL", "duration; 0 disables the default cache", ttlValue, false, false)
	ttl, err := time.ParseDuration(ttlValue)
	if err != nil || ttl < 0 {
		rep.fail(i, fmt.Errorf("QUERY_CACHE_TTL %q is not a non-negative duration (e.g. 30s)", ttlValue))
	} else {
		c.QueryCacheTTL = ttl
	}

	raw := os.Getenv("QUERY_CACHE_TTLS")
	i = rep.add("QUERY_CACHE_TTLS", "comma-separated route=duration pairs", raw, false, false)
	if strings.TrimSpace(raw) == "" {
		return
	}
	ttls := make(map[string]time.Duration)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		pattern, dur, ok := strings.Cut(pair, "=")
		pattern, dur = strings.TrimSpace(pattern), strings.TrimSpace(dur)
		if !ok || !strings.HasPrefix(pattern, "/") || dur == "" {
			rep.fail(i, fmt.Errorf("QUERY_CACHE_TTLS entry %q must be a route pattern=duration pair", pair))
			continue
		}
		v, err := time.ParseDuration(dur)
		if err != nil || v < 0 {
			rep.fail(i, fmt.Errorf("QUERY_CACHE_TTLS %s: %q is not a non-negative duration", pattern, dur))
			continue
		}
		ttls[pattern] = v
	}
	if len(ttls) > 0 {
		c.QueryCacheTTLs = ttls
	}
}

// loadRateLimits reads the HTTP API rate-limit settings. Alternate variable
// names are accepted for compatibility with older deployment configurations;
// the canonical names are documented in .env.example.
func (c *Config) loadRateLimits(rep *Report) {
	enabledValue, enabledName := firstEnv("RATE_LIMIT_ENABLED", "RATE_LIMITING_ENABLED")
	if enabledValue == "" {
		enabledValue = "true"
	}
	i := rep.add("RATE_LIMIT_ENABLED", "boolean", enabledValue, false, false)
	if enabled, err := strconv.ParseBool(enabledValue); err != nil {
		rep.fail(i, fmt.Errorf("%s: %w", enabledName, err))
	} else {
		c.RateLimitEnabled = enabled
	}

	perIPValue, perIPName := firstEnv("RATE_LIMIT_PER_IP", "RATE_LIMIT_IP",
		"RATE_LIMIT_REQUESTS_PER_IP", "RATE_LIMIT_IP_RPM", "RATE_LIMIT_PER_IP_RPM",
		"RATE_LIMIT_IP_PER_MINUTE", "RATE_LIMIT_PER_IP_PER_MINUTE", "RATE_LIMIT_MAX_PER_IP")
	if perIPValue == "" {
		perIPValue = "120"
	}
	i = rep.add("RATE_LIMIT_PER_IP", "non-negative integer; 0 disables", perIPValue, false, false)
	perIP, err := strconv.Atoi(perIPValue)
	if err != nil || perIP < 0 {
		rep.fail(i, fmt.Errorf("%s %q must be a non-negative integer", perIPName, perIPValue))
	} else {
		c.RateLimitPerIP = perIP
	}

	perKeyValue, perKeyName := firstEnv("RATE_LIMIT_PER_KEY", "RATE_LIMIT_KEY",
		"RATE_LIMIT_REQUESTS_PER_KEY", "RATE_LIMIT_KEY_RPM", "RATE_LIMIT_PER_KEY_RPM",
		"RATE_LIMIT_KEY_PER_MINUTE", "RATE_LIMIT_PER_KEY_PER_MINUTE", "RATE_LIMIT_MAX_PER_KEY")
	if perKeyValue == "" {
		perKeyValue = "600"
	}
	i = rep.add("RATE_LIMIT_PER_KEY", "non-negative integer; 0 disables", perKeyValue, false, false)
	perKey, err := strconv.Atoi(perKeyValue)
	if err != nil || perKey < 0 {
		rep.fail(i, fmt.Errorf("%s %q must be a non-negative integer", perKeyName, perKeyValue))
	} else {
		c.RateLimitPerKey = perKey
	}

	windowValue, windowName := firstEnv("RATE_LIMIT_WINDOW", "RATE_LIMIT_PERIOD")
	if windowValue == "" {
		windowValue = "1m"
	}
	i = rep.add("RATE_LIMIT_WINDOW", "positive duration", windowValue, false, false)
	window, err := time.ParseDuration(windowValue)
	if err != nil || window <= 0 {
		rep.fail(i, fmt.Errorf("%s %q must be a positive duration (e.g. 1m)", windowName, windowValue))
	} else {
		c.RateLimitWindow = window
	}
}

// firstEnv returns the first non-empty environment variable among names and
// the name that supplied it (or names[0] when none is set).
func firstEnv(names ...string) (value, name string) {
	for _, n := range names {
		if v := os.Getenv(n); v != "" {
			return v, n
		}
	}
	return "", names[0]
}

func parseWebhookAPIKeys(raw, adminToken string) ([]string, error) {
	seen := map[string]struct{}{adminToken: {}}
	var keys []string
	for _, key := range strings.Split(raw, ",") {
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, errors.New("WEBHOOK_API_KEYS must contain unique, non-empty comma-separated keys")
		}
		if _, ok := seen[key]; ok {
			return nil, errors.New("WEBHOOK_API_KEYS must contain unique, non-empty comma-separated keys")
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	return keys, nil
}

// LoadEventFilter reads INGEST_EVENT_TYPES alone, for commands that need no
// other configuration.
func LoadEventFilter() (soroban.EventFilter, error) {
	f, err := soroban.ParseEventFilter(os.Getenv("INGEST_EVENT_TYPES"))
	if err != nil {
		return f, fmt.Errorf("INGEST_EVENT_TYPES: %w", err)
	}
	return f, nil
}

// loadPosterSecret returns the poster secret from SUPPLY_POSTER_SECRET or,
// preferably, from the file named by SUPPLY_POSTER_SECRET_FILE. Setting both
// is an error. Trailing whitespace is trimmed because secret files written by
// Docker, Kubernetes or echo usually end in a newline.
func loadPosterSecret() (string, error) {
	env := os.Getenv("SUPPLY_POSTER_SECRET")
	path := os.Getenv("SUPPLY_POSTER_SECRET_FILE")
	if env != "" && path != "" {
		return "", errors.New("SUPPLY_POSTER_SECRET and SUPPLY_POSTER_SECRET_FILE are both set; set only one")
	}
	if path == "" {
		return env, nil
	}
	b, err := os.ReadFile(path) //nolint:gosec // the operator names this file in the environment
	if err != nil {
		return "", fmt.Errorf("SUPPLY_POSTER_SECRET_FILE: %w", err)
	}
	return strings.TrimRightFunc(string(b), unicode.IsSpace), nil
}

// IsProduction reports whether the GraphQL endpoint must hide introspection.
func (c Config) IsProduction() bool { return c.Environment == "production" }

// keepAwakeURL picks the URL to ping: KEEP_AWAKE_URL if set ("none" turns
// it off), otherwise Render's RENDER_EXTERNAL_URL plus /healthz, otherwise
// nothing.
func keepAwakeURL(explicit, renderExternal string) string {
	switch {
	case explicit == "none":
		return ""
	case explicit != "":
		return explicit
	case renderExternal != "":
		return strings.TrimRight(renderExternal, "/") + "/healthz"
	default:
		return ""
	}
}

// ResolveSecrets fills PosterSecret and DatabasePassword from p. A credential
// with no *_SECRET_NAME keeps the value from the environment, so either one can
// stay in env vars while the other comes from the backend.
func (c *Config) ResolveSecrets(ctx context.Context, p secrets.Provider) error {
	if p == nil {
		return errors.New("resolve secrets: nil provider")
	}
	var errs []error
	if c.PosterSecretName != "" {
		v, err := p.Get(ctx, c.PosterSecretName)
		if err != nil {
			errs = append(errs, fmt.Errorf("SUPPLY_POSTER_SECRET_NAME %q: %w", c.PosterSecretName, err))
		} else {
			c.PosterSecret = v
		}
	}
	if c.DatabasePasswordName != "" {
		v, err := p.Get(ctx, c.DatabasePasswordName)
		if err != nil {
			errs = append(errs, fmt.Errorf("DATABASE_PASSWORD_SECRET_NAME %q: %w", c.DatabasePasswordName, err))
		} else {
			c.DatabasePassword = v
		}
	}
	if c.DatabaseReadReplicaPasswordName != "" {
		v, err := p.Get(ctx, c.DatabaseReadReplicaPasswordName)
		if err != nil {
			errs = append(errs, fmt.Errorf("DATABASE_READ_REPLICA_PASSWORD_SECRET_NAME %q: %w", c.DatabaseReadReplicaPasswordName, err))
		} else {
			c.DatabaseReadReplicaPassword = v
		}
	}
	return errors.Join(errs...)
}

// LogValue implements slog.LogValuer so that logging a Config records which
// credentials were supplied, never their values.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("profile", c.Profile),
		slog.String("network", c.Network),
		slog.String("secrets_provider", c.SecretsProvider),
		slog.Bool("poster_secret_set", c.PosterSecret != ""),
		slog.Bool("database_password_set", c.DatabasePassword != ""),
		slog.Bool("database_read_replica_url_set", c.DatabaseReadReplicaURL != ""),
		slog.Bool("database_read_replica_password_set", c.DatabaseReadReplicaPassword != ""),
	)
}

// normalizeOrigin validates a CORS origin as an absolute http(s) origin with
// no path, query, fragment or userinfo, and returns its canonical form. Browsers
// send an Origin header without a trailing slash; accepting one here would
// create a whitelist entry that never matches.
func normalizeOrigin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("not a valid origin: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", errors.New("must be an absolute http:// or https:// origin")
	}
	if u.Host == "" {
		return "", errors.New("must include a host")
	}
	if u.User != nil {
		return "", errors.New("must not include userinfo")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("must not include a query or fragment")
	}
	if u.Path != "" && u.Path != "/" {
		return "", errors.New("must not include a path")
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), nil
}

// validateURL checks that raw is an absolute http(s) URL with a host.
func validateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("not a valid URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("must be an absolute http:// or https:// URL")
	}
	if u.Host == "" {
		return errors.New("must include a host")
	}
	return nil
}

func validatePostgresURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("not a valid URL: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return errors.New("must use the postgres:// or postgresql:// scheme")
	}
	if u.Host == "" {
		return errors.New("must include a host")
	}
	return nil
}

// validateRedisURL checks a Redis connection URL accepted by go-redis.
func validateRedisURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("not a valid URL: %w", err)
	}
	switch u.Scheme {
	case "redis", "rediss":
		if u.Host == "" {
			return errors.New("must include a host")
		}
	case "unix":
		if u.Path == "" {
			return errors.New("unix URL must include a socket path")
		}
	default:
		return errors.New("must use redis://, rediss:// or unix://")
	}
	return nil
}

// truncate shortens s to at most n runes, marking the cut with "...".
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-3]) + "..."
}

// PostingEnabled reports whether this instance should post supply snapshots.
func (c Config) PostingEnabled() bool { return c.PosterSecret != "" }

// String implements fmt.Stringer so formatting a Config never reveals the
// poster secret.
func (c Config) String() string { return fmt.Sprintf("%+v", configWithoutSecret(c.redact())) }

// Format implements fmt.Formatter so every fmt verb, including %#v, redacts
// the poster secret instead of bypassing String.
func (c Config) Format(s fmt.State, verb rune) {
	_, _ = fmt.Fprintf(s, fmt.FormatString(s, verb), configWithoutSecret(c.redact()))
}

// configWithoutSecret is a distinct type so fmt does not call Config's own
// String and Format methods on the redacted copy.
type configWithoutSecret Config

// redact replaces each non-empty backend credential with a placeholder.
func (c Config) redact() Config {
	if c.DatabaseURL != "" {
		c.DatabaseURL = "[REDACTED]"
	}
	if c.DatabaseReadReplicaURL != "" {
		c.DatabaseReadReplicaURL = "[REDACTED]"
	}
	if c.PosterSecret != "" {
		c.PosterSecret = "[REDACTED]"
	}
	if c.DatabasePassword != "" {
		c.DatabasePassword = "[REDACTED]"
	}
	if c.Backup.SecretAccessKey != "" {
		c.Backup.SecretAccessKey = "[REDACTED]"
	}
	if c.Pushgateway.Password != "" {
		c.Pushgateway.Password = "[REDACTED]"
	}
	if c.DatabaseReadReplicaPassword != "" {
		c.DatabaseReadReplicaPassword = "[REDACTED]"
	}
	return c
}

// LogLevels holds the configured log level names for the indexer and its
// individual components.
type LogLevels struct {
	Default string
	API     string
	Worker  string
	Ingest  string
}

// LoadLogLevels reads LOG_LEVEL and component-specific overrides
// (LOG_LEVEL_API, LOG_LEVEL_WORKER, LOG_LEVEL_INGEST) from the environment.
// Unset or empty component variables fall back to LOG_LEVEL.
func LoadLogLevels() LogLevels {
	// An unknown profile is reported by Validate; it has no defaults here.
	profile, _ := currentProfile()
	def := profile.envOr("LOG_LEVEL", "info")
	return LogLevels{
		Default: def,
		API:     envOr("LOG_LEVEL_API", def),
		Worker:  envOr("LOG_LEVEL_WORKER", def),
		Ingest:  envOr("LOG_LEVEL_INGEST", def),
	}
}

// ParseLogLevel converts a level name ("debug", "info", "warn", "error") into
// a slog.Level, defaulting to slog.LevelInfo for unrecognized values.
func ParseLogLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func envOr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

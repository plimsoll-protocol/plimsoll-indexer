package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/clients/rpcclient"
	"github.com/stellar/go-stellar-sdk/keypair"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/netclient"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/worker"
)

// post-supply runs one supply-poster pass without a database.
//
// The long-running indexer is the normal way supply reaches the chain, but it
// needs Postgres and a host that stays up. When the hosted testnet instance
// went down, the demo's supply snapshots aged past every vault's max_age and
// is_covered answered false for an asset backed at 102%, although nothing in
// the reserve side had changed. This subcommand is the same poster (the same
// Horizon breakdown, hash, cross-checks and post_supply call) with its
// breakdown bodies written to a directory instead of a table, so a scheduled
// job can keep a deployment's supply fresh on its own.
//
//	SUPPLY_POSTER_SECRET=S... plimsoll-indexer post-supply \
//	  --asset PUSD:GBIE...:CCHP... --asset QUSD:GCCM...:CBSQ... \
//	  --breakdowns ./breakdowns
//
// Each breakdown is saved as <hash>.json, so anyone holding the file can
// recompute the breakdown_hash that went on chain.
func runPostSupplyCommand(args []string) int {
	return postSupply(args, os.Getenv, os.Stdout, os.Stderr)
}

// Testnet defaults, so the demo job needs nothing but the poster's key.
const (
	defaultPostSupplyRPC      = "https://soroban-testnet.stellar.org"
	defaultPostSupplyHorizon  = "https://horizon-testnet.stellar.org"
	defaultPostSupplyLedgerID = "CC2QQ7R4FLPHZP7KA5AO4IASXXICTG6N4GQXCXITTEBNYQEYTYXKMN4D"
	testnetPassphrase         = "Test SDF Network ; September 2015"
)

// newPoster is replaced in tests: it is the only part of the command that
// talks to the network.
var newPoster = func(o postSupplyOptions, signer *keypair.Full, store *fileBreakdownStore, log *slog.Logger) (supplyPass, func()) {
	rpc := rpcclient.NewClient(o.rpcURL, netclient.New(30*time.Second, netclient.DefaultKeepAlive))
	hz := horizon.NewClient(o.horizonURL)
	hz.HTTP = netclient.New(20*time.Second, netclient.DefaultKeepAlive)
	return &worker.Poster{
		Horizon: hz,
		RPC:     rpc,
		Invoker: &soroban.Invoker{
			RPC:        rpc,
			Signer:     signer,
			Passphrase: o.passphrase,
		},
		Store:    store,
		LedgerID: o.ledgerID,
		// Every pass in a fresh directory reposts: a snapshot whose breakdown
		// this run cannot serve is replaced with one it can.
		RepostAfter:  o.repostAfter,
		DecimalCheck: true,
		Log:          log,
		Now:          time.Now,
	}, func() { _ = rpc.Close() }
}

type supplyPass interface {
	Run(ctx context.Context) error
}

type postSupplyOptions struct {
	rpcURL, horizonURL, ledgerID, passphrase string
	breakdownDir                             string
	repostAfter                              time.Duration
	timeout                                  time.Duration
	assets                                   []coverage.Asset
}

// assetFlag collects repeated --asset CODE:ISSUER:SAC values.
type assetFlag []coverage.Asset

func (a *assetFlag) String() string {
	parts := make([]string, len(*a))
	for i, as := range *a {
		parts[i] = as.Code + ":" + as.Issuer + ":" + as.SAC
	}
	return strings.Join(parts, ",")
}

var assetCodePattern = regexp.MustCompile(`^[A-Za-z0-9]{1,12}$`)

func (a *assetFlag) Set(v string) error {
	parts := strings.Split(v, ":")
	if len(parts) != 3 {
		return fmt.Errorf("want CODE:ISSUER:SAC, got %q", v)
	}
	code, issuer, sac := parts[0], parts[1], parts[2]
	if !assetCodePattern.MatchString(code) {
		return fmt.Errorf("asset code %q is not 1-12 alphanumerics", code)
	}
	if len(issuer) != 56 || issuer[0] != 'G' {
		return fmt.Errorf("issuer %q is not a G... account", issuer)
	}
	if len(sac) != 56 || sac[0] != 'C' {
		return fmt.Errorf("sac %q is not a C... contract", sac)
	}
	*a = append(*a, coverage.Asset{Code: code, Issuer: issuer, SAC: sac})
	return nil
}

func postSupply(args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("post-supply", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var assets assetFlag
	o := postSupplyOptions{}
	fs.Var(&assets, "asset", "asset to post, as CODE:ISSUER:SAC (repeatable, at least one)")
	fs.StringVar(&o.rpcURL, "rpc", defaultPostSupplyRPC, "Soroban RPC URL")
	fs.StringVar(&o.horizonURL, "horizon", defaultPostSupplyHorizon, "Horizon URL the supply is read from")
	fs.StringVar(&o.ledgerID, "ledger-id", defaultPostSupplyLedgerID, "coverage-ledger contract ID")
	fs.StringVar(&o.passphrase, "passphrase", testnetPassphrase, "network passphrase")
	fs.StringVar(&o.breakdownDir, "breakdowns", "breakdowns", "directory each posted breakdown is written to as <hash>.json")
	fs.DurationVar(&o.repostAfter, "repost-after", 6*time.Hour, "repost an unchanged supply once its snapshot is this old")
	fs.DurationVar(&o.timeout, "timeout", 3*time.Minute, "give up after this long")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if len(assets) == 0 {
		fmt.Fprintln(stderr, "post-supply: at least one --asset CODE:ISSUER:SAC is required")
		return 2
	}
	o.assets = assets

	secret := getenv("SUPPLY_POSTER_SECRET")
	if secret == "" {
		fmt.Fprintln(stderr, "post-supply: SUPPLY_POSTER_SECRET is not set")
		return 2
	}
	signer, err := keypair.ParseFull(secret)
	if err != nil {
		fmt.Fprintln(stderr, "post-supply: SUPPLY_POSTER_SECRET is not a valid secret seed")
		return 2
	}
	if err := os.MkdirAll(o.breakdownDir, 0o750); err != nil {
		fmt.Fprintf(stderr, "post-supply: %v\n", err)
		return 1
	}

	store := &fileBreakdownStore{dir: o.breakdownDir, assets: o.assets}
	log := slog.New(slog.NewTextHandler(stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	log.Info("posting supply", "poster", signer.Address(), "ledger_id", o.ledgerID, "assets", assets.String())

	pass, closeFn := newPoster(o, signer, store, log)
	defer closeFn()
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()
	if err := pass.Run(ctx); err != nil {
		fmt.Fprintf(stderr, "post-supply: %v\n", err)
		return 1
	}
	for _, hash := range store.confirmed {
		fmt.Fprintf(stdout, "on chain: breakdown %s (%s)\n", hash, filepath.Join(o.breakdownDir, hash+".json"))
	}
	if len(store.confirmed) == 0 {
		fmt.Fprintln(stdout, "nothing to post: every snapshot is current")
	}
	return 0
}

// fileBreakdownStore is the poster's storage when there is no database: the
// asset list comes from flags and each breakdown is a file named by its hash.
type fileBreakdownStore struct {
	dir       string
	assets    []coverage.Asset
	confirmed []string
}

var breakdownHashPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (s *fileBreakdownStore) path(hash string) (string, error) {
	if !breakdownHashPattern.MatchString(hash) {
		return "", fmt.Errorf("breakdown hash %q is not 64 hex characters", hash)
	}
	return filepath.Join(s.dir, hash+".json"), nil
}

func (s *fileBreakdownStore) ListAssets(context.Context) ([]coverage.Asset, error) {
	return s.assets, nil
}

func (s *fileBreakdownStore) HasBreakdown(_ context.Context, hash string) (bool, error) {
	p, err := s.path(hash)
	if err != nil {
		// A hash this store could never have written is simply not servable.
		return false, nil
	}
	_, err = os.Stat(p)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (s *fileBreakdownStore) SaveBreakdown(_ context.Context, hash, _ string, body []byte) error {
	p, err := s.path(hash)
	if err != nil {
		return err
	}
	return os.WriteFile(p, body, 0o600)
}

func (s *fileBreakdownStore) ConfirmBreakdown(_ context.Context, hash string) error {
	for _, h := range s.confirmed {
		if h == hash {
			return nil
		}
	}
	s.confirmed = append(s.confirmed, hash)
	return nil
}

// DeleteUnconfirmedBreakdowns keeps every file: a run is short, and a body
// whose post failed is still evidence of what was about to be signed.
func (s *fileBreakdownStore) DeleteUnconfirmedBreakdowns(context.Context, time.Duration) (int64, error) {
	return 0, nil
}

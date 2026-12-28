package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/keypair"
)

const (
	testIssuer = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	testSAC    = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"
	testHash   = "3500627ec7977332b7686052fca628e8961b80fb49e0c7104fd0c7b69264cd38"
)

func TestAssetFlagParsesAndRejects(t *testing.T) {
	var a assetFlag
	if err := a.Set("PUSD:" + testIssuer + ":" + testSAC); err != nil {
		t.Fatalf("valid asset rejected: %v", err)
	}
	if len(a) != 1 || a[0].Code != "PUSD" || a[0].Issuer != testIssuer || a[0].SAC != testSAC {
		t.Fatalf("parsed %+v", a)
	}
	for _, bad := range []string{
		"PUSD",
		"PUSD:" + testIssuer,
		"TOOLONGCODE123:" + testIssuer + ":" + testSAC,
		"PU-SD:" + testIssuer + ":" + testSAC,
		"PUSD:" + testSAC + ":" + testSAC,
		"PUSD:" + testIssuer + ":" + testIssuer,
	} {
		if err := a.Set(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestFileBreakdownStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	s := &fileBreakdownStore{dir: t.TempDir()}

	has, err := s.HasBreakdown(ctx, testHash)
	if err != nil || has {
		t.Fatalf("empty store: has=%v err=%v", has, err)
	}
	if err := s.SaveBreakdown(ctx, testHash, testSAC, []byte(`{"total":"1"}`)); err != nil {
		t.Fatal(err)
	}
	has, err = s.HasBreakdown(ctx, testHash)
	if err != nil || !has {
		t.Fatalf("after save: has=%v err=%v", has, err)
	}
	body, err := os.ReadFile(filepath.Join(s.dir, testHash+".json"))
	if err != nil || string(body) != `{"total":"1"}` {
		t.Fatalf("body %q err %v", body, err)
	}

	_ = s.ConfirmBreakdown(ctx, testHash)
	_ = s.ConfirmBreakdown(ctx, testHash)
	if len(s.confirmed) != 1 {
		t.Fatalf("confirmed %v, want one entry", s.confirmed)
	}
	if n, err := s.DeleteUnconfirmedBreakdowns(ctx, 0); n != 0 || err != nil {
		t.Fatalf("delete removed %d, err %v", n, err)
	}
}

func TestFileBreakdownStoreRefusesPathsOutsideItsDirectory(t *testing.T) {
	ctx := context.Background()
	s := &fileBreakdownStore{dir: t.TempDir()}
	if err := s.SaveBreakdown(ctx, "../escape", testSAC, []byte("x")); err == nil {
		t.Fatal("saved a breakdown under a non-hash name")
	}
	if has, err := s.HasBreakdown(ctx, "../escape"); has || err != nil {
		t.Fatalf("non-hash name: has=%v err=%v", has, err)
	}
}

type stubPass struct {
	store *fileBreakdownStore
	err   error
}

func (p stubPass) Run(ctx context.Context) error {
	if p.err != nil {
		return p.err
	}
	if err := p.store.SaveBreakdown(ctx, testHash, testSAC, []byte("{}")); err != nil {
		return err
	}
	return p.store.ConfirmBreakdown(ctx, testHash)
}

func withStubPoster(t *testing.T, runErr error) *postSupplyOptions {
	t.Helper()
	var got postSupplyOptions
	orig := newPoster
	newPoster = func(o postSupplyOptions, _ *keypair.Full, s *fileBreakdownStore, _ *slog.Logger) (supplyPass, func()) {
		got = o
		return stubPass{store: s, err: runErr}, func() {}
	}
	t.Cleanup(func() { newPoster = orig })
	return &got
}

func envWith(secret string) func(string) string {
	return func(k string) string {
		if k == "SUPPLY_POSTER_SECRET" {
			return secret
		}
		return ""
	}
}

func TestPostSupplyRunsThePosterAndReportsBreakdowns(t *testing.T) {
	got := withStubPoster(t, nil)
	dir := t.TempDir()
	var out, errOut bytes.Buffer
	code := postSupply([]string{"--asset", "PUSD:" + testIssuer + ":" + testSAC, "--breakdowns", dir},
		envWith(keypair.MustRandom().Seed()), &out, &errOut)
	if code != 0 {
		t.Fatalf("exit %d, stderr %s", code, errOut.String())
	}
	if got.ledgerID != defaultPostSupplyLedgerID || got.passphrase != testnetPassphrase {
		t.Errorf("defaults not applied: %+v", got)
	}
	if len(got.assets) != 1 || got.assets[0].SAC != testSAC {
		t.Errorf("assets %+v", got.assets)
	}
	if !strings.Contains(out.String(), "on chain: breakdown "+testHash) {
		t.Errorf("stdout missing breakdown line:\n%s", out.String())
	}
	if _, err := os.Stat(filepath.Join(dir, testHash+".json")); err != nil {
		t.Errorf("breakdown file not written: %v", err)
	}
}

func TestPostSupplyFailsWhenThePassFails(t *testing.T) {
	withStubPoster(t, errors.New("rpc down"))
	var out, errOut bytes.Buffer
	code := postSupply([]string{"--asset", "PUSD:" + testIssuer + ":" + testSAC, "--breakdowns", t.TempDir()},
		envWith(keypair.MustRandom().Seed()), &out, &errOut)
	if code != 1 || !strings.Contains(errOut.String(), "rpc down") {
		t.Fatalf("exit %d stderr %q", code, errOut.String())
	}
}

func TestPostSupplyRejectsBadInvocations(t *testing.T) {
	withStubPoster(t, nil)
	asset := []string{"--asset", "PUSD:" + testIssuer + ":" + testSAC}
	cases := []struct {
		name   string
		args   []string
		secret string
		want   string
	}{
		{"no assets", nil, keypair.MustRandom().Seed(), "at least one --asset"},
		{"no secret", asset, "", "SUPPLY_POSTER_SECRET is not set"},
		{"bad secret", asset, "SNOTASEED", "not a valid secret seed"},
		{"bad asset", []string{"--asset", "nope"}, keypair.MustRandom().Seed(), "CODE:ISSUER:SAC"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			args := append(append([]string{}, c.args...), "--breakdowns", t.TempDir())
			if code := postSupply(args, envWith(c.secret), &out, &errOut); code != 2 {
				t.Fatalf("exit %d, want 2", code)
			}
			if !strings.Contains(errOut.String(), c.want) {
				t.Fatalf("stderr %q, want %q", errOut.String(), c.want)
			}
		})
	}
}

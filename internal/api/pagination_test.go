package api

import (
	"net/http/httptest"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

func TestAssetsAcceptOffsetAndCursorPagination(t *testing.T) {
	tagged := [3]coverage.Asset{}
	for i := range tagged {
		tagged[i] = coverage.Asset{
			SAC: "CSAC" + string(rune('1'+i)), Code: string(rune('A' + i)), Issuer: "GISS",
			ListedLedger: uint32(i + 1), ListedAt: now,
		}
	}
	f := &fake{assets: []coverage.Asset{tagged[2], tagged[0], tagged[1]}}
	srv := serverFor(f)
	defer srv.Close()

	second := get(t, srv, "/v1/assets?limit=1&offset=1", 200)
	assets := second["assets"].([]any)
	if len(assets) != 1 || assets[0].(map[string]any)["code"] != "B" {
		t.Fatalf("offset page = %+v, want asset B", assets)
	}
	if second["next_offset"] != float64(2) {
		t.Fatalf("next_offset = %v, want 2", second["next_offset"])
	}
	cursor, ok := second["next_cursor"].(string)
	if !ok || cursor == "" {
		t.Fatalf("offset page has no next_cursor: %+v", second)
	}

	third := get(t, srv, "/v1/assets?limit=1&cursor="+cursor, 200)
	assets = third["assets"].([]any)
	if len(assets) != 1 || assets[0].(map[string]any)["code"] != "C" {
		t.Fatalf("cursor page = %+v, want asset C", assets)
	}
	if third["next_offset"] != nil || third["next_cursor"] != nil {
		t.Fatalf("last page has next fields: %+v", third)
	}

	if body := get(t, srv, "/v1/assets?limit=1&offset=1&cursor="+cursor, 400); body["code"] != codeInvalidPagination {
		t.Fatalf("mixed pagination: %+v", body)
	}
}

func TestIssuersAcceptOffsetAndCursorPagination(t *testing.T) {
	srv := serverFor(issuersFixture())
	defer srv.Close()

	second := get(t, srv, "/v1/issuers?limit=1&offset=1", 200)
	issuers := second["issuers"].([]any)
	if len(issuers) != 1 || issuers[0].(map[string]any)["issuer"] != "GAUD" {
		t.Fatalf("offset page = %+v, want GAUD", issuers)
	}
	if second["next_offset"] != float64(2) {
		t.Fatalf("next_offset = %v, want 2", second["next_offset"])
	}
	cursor, ok := second["next_cursor"].(string)
	if !ok || cursor == "" {
		t.Fatalf("offset page has no next_cursor: %+v", second)
	}

	third := get(t, srv, "/v1/issuers?limit=1&cursor="+cursor, 200)
	issuers = third["issuers"].([]any)
	if len(issuers) != 1 || issuers[0].(map[string]any)["issuer"] != "GBARE" {
		t.Fatalf("cursor page = %+v, want GBARE", issuers)
	}
	if third["next_cursor"] != nil {
		t.Fatalf("last page has next_cursor: %+v", third)
	}

	if body := get(t, srv, "/v1/issuers?limit=1&offset=0&cursor="+cursor, 400); body["code"] != codeInvalidPagination {
		t.Fatalf("mixed pagination: %+v", body)
	}
}

func TestReportersAcceptCursorPagination(t *testing.T) {
	f := &fake{reporterList: []coverage.Reporter{
		{Address: "GA", Role: coverage.RoleAuditor, Name: "Alpha", Active: true, UpdatedAt: now},
		{Address: "GB", Role: coverage.RoleAuditor, Name: "Beta", Active: true, UpdatedAt: now},
		{Address: "GC", Role: coverage.RoleAuditor, Name: "Gamma", Active: true, UpdatedAt: now},
	}}
	srv := serverFor(f)
	defer srv.Close()

	first := get(t, srv, "/v1/reporters?limit=1", 200)
	if got := first["reporters"].([]any); len(got) != 1 || got[0].(map[string]any)["address"] != "GA" {
		t.Fatalf("first page = %+v", got)
	}
	if first["next_offset"] != float64(1) {
		t.Fatalf("next_offset = %v, want 1", first["next_offset"])
	}
	cursor, ok := first["next_cursor"].(string)
	if !ok || cursor == "" {
		t.Fatalf("first page has no next_cursor: %+v", first)
	}

	second := get(t, srv, "/v1/reporters?limit=1&cursor="+cursor, 200)
	if got := second["reporters"].([]any); len(got) != 1 || got[0].(map[string]any)["address"] != "GB" {
		t.Fatalf("cursor page = %+v, want GB", got)
	}
	if second["next_offset"] != float64(2) {
		t.Fatalf("next_offset = %v, want 2", second["next_offset"])
	}

	last := get(t, srv, "/v1/reporters?limit=1&offset=2", 200)
	if got := last["reporters"].([]any); len(got) != 1 || got[0].(map[string]any)["address"] != "GC" {
		t.Fatalf("last page = %+v, want GC", got)
	}
	if last["next_offset"] != nil || last["next_cursor"] != nil {
		t.Fatalf("last page has next fields: %+v", last)
	}

	if body := get(t, srv, "/v1/reporters?limit=1&offset=0&cursor="+cursor, 400); body["code"] != codeInvalidPagination {
		t.Fatalf("mixed pagination: %+v", body)
	}
}

func TestPaginationRejectsMalformedCursor(t *testing.T) {
	srv := serverFor(&fake{})
	defer srv.Close()

	for _, path := range []string{
		"/v1/reporters?cursor=not-a-cursor",
		"/v1/reporters?cursor=" + encodeOffsetCursor(-1),
		"/v1/disputes?cursor=not-a-cursor",
		"/v1/assets/covered?cursor=nope",
	} {
		if body := get(t, srv, path, 400); body["code"] != codeInvalidCursor {
			t.Errorf("%s: code = %v, want %s", path, body["code"], codeInvalidCursor)
		}
	}
}

// TestOffsetCursorRoundTrip guards the token format: a cursor must decode to
// the offset it was built from.
func TestOffsetCursorRoundTrip(t *testing.T) {
	token := encodeOffsetCursor(42)
	w := httptest.NewRecorder()
	got, ok := parseOffsetCursor(w, token)
	if !ok {
		t.Fatalf("parseOffsetCursor(%q) failed: %d %s", token, w.Code, w.Body.String())
	}
	if got.Version != 1 || got.Offset != 42 {
		t.Fatalf("cursor = %+v, want version 1 offset 42", got)
	}
	if w2 := httptest.NewRecorder(); func() bool { _, ok := parseOffsetCursor(w2, token+"!"); return ok }() {
		t.Fatal("malformed cursor was accepted")
	}
}

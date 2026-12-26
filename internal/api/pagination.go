package api

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// offsetCursor is the opaque cursor used by in-memory paginated list
// endpoints. It records the next offset in the same base64url JSON form as the
// keyset cursors on /v1/assets and /v1/issuers, so clients treat every cursor
// as an opaque token.
type offsetCursor struct {
	Version int `json:"v"`
	Offset  int `json:"offset"`
}

// PageRequest is a parsed limit + offset/cursor request. Cursor is true when
// the offset came from an opaque ?cursor= token, so the response should carry
// next_cursor instead of next_offset.
type PageRequest struct {
	Limit  int
	Offset int
	Cursor bool
}

// parsePageRequest reads ?limit, ?offset and ?cursor for endpoints that
// paginate an in-memory list. Both pagination options are accepted; sending
// both in one request is an error so the response shape is unambiguous.
func parsePageRequest(w http.ResponseWriter, r *http.Request) (PageRequest, bool) {
	limit, ok := parseLimit(w, r)
	if !ok {
		return PageRequest{}, false
	}
	q := r.URL.Query()
	offset := 0
	if v := q.Get("offset"); v != "" {
		var ok bool
		offset, ok = parseOffset(w, r)
		if !ok {
			return PageRequest{}, false
		}
	}
	token := q.Get("cursor")
	if token == "" {
		return PageRequest{Limit: limit, Offset: offset}, true
	}
	if q.Has("offset") && q.Get("offset") != "" {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidPagination,
			"use either cursor or offset, not both",
			map[string]any{"parameters": []string{"cursor", "offset"}})
		return PageRequest{}, false
	}
	cursor, ok := parseOffsetCursor(w, token)
	if !ok {
		return PageRequest{}, false
	}
	return PageRequest{Limit: limit, Offset: cursor.Offset, Cursor: true}, true
}

// parseOffsetCursor decodes an opaque offset cursor and rejects malformed or
// unknown-version tokens.
func parseOffsetCursor(w http.ResponseWriter, token string) (offsetCursor, bool) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return offsetCursor{}, false
	}
	var cursor offsetCursor
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cursor); err != nil || cursor.Version != 1 || cursor.Offset < 0 {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return offsetCursor{}, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return offsetCursor{}, false
	}
	return cursor, true
}

// assetPageCursor is the union of the keyset cursor used by /v1/assets and the
// opaque offset cursor returned when the endpoint is called with ?offset=.
type assetPageCursor struct {
	Version int    `json:"v"`
	Code    string `json:"code"`
	Issuer  string `json:"issuer"`
	Offset  *int   `json:"offset"`
}

// parseAssetPaginationCursor accepts either a keyset cursor or an offset
// cursor for /v1/assets. Exactly one of the two results is non-nil when a
// token was supplied.
func parseAssetPaginationCursor(w http.ResponseWriter, r *http.Request) (*assetCursor, *int, bool) {
	token := r.URL.Query().Get("cursor")
	if token == "" {
		return nil, nil, true
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	var tokenValue assetPageCursor
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tokenValue); err != nil || tokenValue.Version != 1 {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	if tokenValue.Offset != nil {
		if *tokenValue.Offset < 0 || tokenValue.Code != "" || tokenValue.Issuer != "" {
			writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
			return nil, nil, false
		}
		offset := *tokenValue.Offset
		return nil, &offset, true
	}
	if tokenValue.Code == "" || tokenValue.Issuer == "" {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	return &assetCursor{Version: 1, Code: tokenValue.Code, Issuer: tokenValue.Issuer}, nil, true
}

// issuerPageCursor is the union of the keyset cursor used by /v1/issuers and
// the opaque offset cursor returned when the endpoint is called with ?offset=.
type issuerPageCursor struct {
	Version    int    `json:"v"`
	AssetCount int    `json:"asset_count"`
	Issuer     string `json:"issuer"`
	Offset     *int   `json:"offset"`
}

// parseIssuerPaginationCursor accepts either a keyset cursor or an offset
// cursor for /v1/issuers.
func parseIssuerPaginationCursor(w http.ResponseWriter, r *http.Request) (*issuerCursor, *int, bool) {
	token := r.URL.Query().Get("cursor")
	if token == "" {
		return nil, nil, true
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != token {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	var tokenValue issuerPageCursor
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&tokenValue); err != nil || tokenValue.Version != 1 {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	if tokenValue.Offset != nil {
		if *tokenValue.Offset < 0 || tokenValue.AssetCount != 0 || tokenValue.Issuer != "" {
			writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
			return nil, nil, false
		}
		offset := *tokenValue.Offset
		return nil, &offset, true
	}
	if tokenValue.AssetCount < 1 || tokenValue.Issuer == "" {
		writeError(w, http.StatusBadRequest, codeInvalidCursor, "invalid cursor")
		return nil, nil, false
	}
	return &issuerCursor{Version: 1, AssetCount: tokenValue.AssetCount, Issuer: tokenValue.Issuer}, nil, true
}

// encodeOffsetCursor returns the opaque cursor for offset.
func encodeOffsetCursor(offset int) string {
	raw, _ := json.Marshal(offsetCursor{Version: 1, Offset: offset})
	return base64.RawURLEncoding.EncodeToString(raw)
}

// setNextPage adds the next-page fields to body. Both forms are returned
// together: next_offset for offset clients and next_cursor for cursor clients,
// so a client can switch style mid-walk without losing its position.
func setNextPage(body map[string]any, req PageRequest, next *int) {
	if next == nil {
		return
	}
	body["next_offset"] = *next
	body["next_cursor"] = encodeOffsetCursor(*next)
}

// rejectMixedPagination answers 400 when both ?cursor and ?offset are sent to a
// keyset-paginated endpoint.
func rejectMixedPagination(w http.ResponseWriter, r *http.Request) bool {
	q := r.URL.Query()
	if q.Get("cursor") != "" && q.Get("offset") != "" {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidPagination,
			"use either cursor or offset, not both",
			map[string]any{"parameters": []string{"cursor", "offset"}})
		return false
	}
	return true
}

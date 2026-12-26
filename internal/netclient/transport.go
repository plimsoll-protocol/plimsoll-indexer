package netclient

import (
	"net/http"
)

// AcceptEncodingTransport injects Accept-Encoding to support standard compression.
type AcceptEncodingTransport struct {
	RT http.RoundTripper
}

func (t *AcceptEncodingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("Accept-Encoding", "gzip, deflate, br")
	return t.RT.RoundTrip(req)
}

package store

import (
	"context"
	"testing"
)

func TestDBHealth(t *testing.T) {
	s, _ := openStore(t)
	h, err := s.DBHealth(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if h.Latency <= 0 || h.OpenConnections < 1 || h.IdleConnections > h.OpenConnections {
		t.Errorf("health = %+v", h)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.DBHealth(ctx); err == nil {
		t.Error("a probe that could not run reported no error")
	}
}

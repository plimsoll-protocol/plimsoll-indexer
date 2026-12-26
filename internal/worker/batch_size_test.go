package worker

import (
	"context"
	"testing"
)

func TestIngesterUsesConfiguredBatchSize(t *testing.T) {
	rpc := &fakeRPC{latest: 100}
	in := newIngester(rpc, &fakeStore{})
	in.BatchSize = 25
	if err := in.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(rpc.limits) == 0 || rpc.limits[len(rpc.limits)-1] != 25 {
		t.Fatalf("getEvents pagination limits = %v, want last 25", rpc.limits)
	}

	rpc = &fakeRPC{latest: 100}
	in = newIngester(rpc, &fakeStore{})
	if err := in.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(rpc.limits) == 0 || rpc.limits[len(rpc.limits)-1] != 200 {
		t.Fatalf("getEvents pagination limits = %v, want default 200", rpc.limits)
	}
}

func TestReporterIngesterUsesConfiguredBatchSize(t *testing.T) {
	rpc := &fakeRPC{latest: 100}
	in := newIngester(rpc, &fakeStore{})
	in.RegistryID = "CREGISTRY"
	in.BatchSize = 50
	if err := in.RunReporters(context.Background()); err != nil {
		t.Fatalf("RunReporters: %v", err)
	}
	if len(rpc.limits) == 0 || rpc.limits[len(rpc.limits)-1] != 50 {
		t.Fatalf("getEvents pagination limits = %v, want last 50", rpc.limits)
	}
}

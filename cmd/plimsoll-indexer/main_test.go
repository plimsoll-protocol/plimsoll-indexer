package main

import (
	"bytes"
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

func TestScheduledJobDoesNotOverlapTicks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	jobs := &jobGroup{}
	var running atomic.Int32
	var overlapped atomic.Bool

	jobs.startEvery(ctx, "overlap", 5*time.Millisecond, log, func(context.Context) error {
		if running.Add(1) != 1 {
			overlapped.Store(true)
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		return nil
	})

	time.Sleep(70 * time.Millisecond)
	cancel()
	jobs.wait(time.Second, log)
	if overlapped.Load() {
		t.Fatal("scheduled job overlapped a ticker")
	}
}

func TestScheduledJobStopsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	jobs := &jobGroup{}
	stopped := make(chan struct{})

	jobs.startEvery(ctx, "shutdown", time.Hour, log, func(ctx context.Context) error {
		<-ctx.Done()
		close(stopped)
		return nil
	})

	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("scheduled job did not stop when shutdown was cancelled")
	}
	jobs.wait(time.Second, log)
}

func TestJobGroupWaitsForSlowJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	jobs := &jobGroup{}
	release := make(chan struct{})
	log := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))

	jobs.startEvery(ctx, "slow", time.Hour, log, func(context.Context) error {
		<-release
		return nil
	})

	select {
	case <-release:
		t.Fatal("job unexpectedly started")
	default:
	}

	cancel()
	waited := make(chan struct{})
	go func() {
		jobs.wait(time.Second, log)
		close(waited)
	}()

	select {
	case <-waited:
		t.Fatal("wait returned before the slow job finished")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	select {
	case <-waited:
	case <-time.After(time.Second):
		t.Fatal("wait did not return after the slow job finished")
	}
}

func TestJobGroupDeadlineReportsRunningJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	jobs := &jobGroup{}
	release := make(chan struct{})
	var logOutput bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logOutput, nil))

	jobs.startEvery(ctx, "slow", time.Hour, log, func(context.Context) error {
		<-release
		return nil
	})

	time.Sleep(10 * time.Millisecond)
	cancel()
	start := time.Now()
	jobs.wait(20*time.Millisecond, log)
	if elapsed := time.Since(start); elapsed < 15*time.Millisecond {
		t.Fatalf("deadline wait returned too early: %v", elapsed)
	}
	if !bytes.Contains(logOutput.Bytes(), []byte("shutdown deadline reached")) {
		t.Fatalf("deadline log missing: %s", logOutput.String())
	}
	if !bytes.Contains(logOutput.Bytes(), []byte("slow")) {
		t.Fatalf("deadline log did not name slow job: %s", logOutput.String())
	}

	close(release)
	jobs.wait(time.Second, log)
}

// During graceful shutdown, running work keeps its live context after the stop
// context is cancelled so an in-flight transaction can finish.
func TestJobGroupLetsInFlightWorkFinishAfterStop(t *testing.T) {
	stopCtx, cancelStop := context.WithCancel(context.Background())
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	jobs := &jobGroup{workCtx: workCtx}
	log := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	started := make(chan struct{})
	release := make(chan struct{})
	var sawCancelled bool

	jobs.startEvery(stopCtx, "poster", time.Hour, log, func(ctx context.Context) error {
		close(started)
		<-release
		sawCancelled = ctx.Err() != nil
		return nil
	})
	<-started
	cancelStop()

	waited := make(chan bool)
	go func() { waited <- jobs.wait(time.Second, log) }()
	select {
	case ok := <-waited:
		t.Fatalf("wait returned before work finished (ok=%v)", ok)
	case <-time.After(20 * time.Millisecond):
	}
	if workCtx.Err() != nil {
		t.Fatal("work context cancelled before the job finished")
	}
	close(release)
	select {
	case ok := <-waited:
		if !ok {
			t.Fatal("wait reported a timeout after the job finished")
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not return after the job finished")
	}
	if sawCancelled {
		t.Fatal("in-flight work was cancelled by SIGTERM")
	}
}

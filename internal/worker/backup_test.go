package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/backup"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type fakeBackupStore struct {
	body string
	err  error
}

func (f *fakeBackupStore) WriteBackup(_ context.Context, w io.Writer, info store.BackupInfo) (store.BackupSummary, error) {
	if _, err := io.WriteString(w, f.body); err != nil {
		return store.BackupSummary{}, err
	}
	return store.BackupSummary{BackupInfo: info}, f.err
}

type fakeBucket struct {
	objects   []backup.Object // newest first
	uploaded  bytes.Buffer
	uploadErr error
	deleteErr error
}

func (f *fakeBucket) Key(t time.Time) string { return t.Format(time.RFC3339) }

func (f *fakeBucket) List(context.Context) ([]backup.Object, error) {
	return slices.Clone(f.objects), nil
}

func (f *fakeBucket) Upload(_ context.Context, key string, r io.Reader) (int64, error) {
	if f.uploadErr != nil {
		return 0, f.uploadErr
	}
	n, err := f.uploaded.ReadFrom(r)
	if err != nil {
		return 0, err
	}
	at, _ := time.Parse(time.RFC3339, key)
	f.objects = slices.Insert(f.objects, 0, backup.Object{Key: key, CreatedAt: at})
	return n, nil
}

func (f *fakeBucket) Delete(_ context.Context, key string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.objects = slices.DeleteFunc(f.objects, func(o backup.Object) bool { return o.Key == key })
	return nil
}

type fakeGauge struct{ value float64 }

func (g *fakeGauge) Set(v float64, _ ...string) { g.value = v }

var backupNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func newBackup(db *fakeBackupStore, bucket *fakeBucket, ages ...time.Duration) (*Backup, *fakeGauge) {
	for _, age := range ages {
		at := backupNow.Add(-age)
		bucket.objects = append(bucket.objects, backup.Object{Key: bucket.Key(at), CreatedAt: at})
	}
	g := &fakeGauge{}
	return &Backup{
		Store: db, Bucket: bucket, Interval: 24 * time.Hour, Keep: 2, LastSuccess: g,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: func() time.Time { return backupNow },
	}, g
}

func TestBackupRunsOnlyWhenDue(t *testing.T) {
	bucket := &fakeBucket{}
	job, g := newBackup(&fakeBackupStore{body: "data"}, bucket, 23*time.Hour)
	if err := job.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(bucket.objects) != 1 || g.value != float64(backupNow.Add(-23*time.Hour).Unix()) {
		t.Fatalf("a backup was taken early: %v, gauge %v", bucket.objects, g.value)
	}

	for _, ages := range [][]time.Duration{nil, {24 * time.Hour}} {
		bucket := &fakeBucket{}
		job, g := newBackup(&fakeBackupStore{body: "data"}, bucket, ages...)
		if err := job.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if bucket.uploaded.String() != "data" || g.value != float64(backupNow.Unix()) {
			t.Errorf("ages %v: uploaded %q, gauge %v", ages, bucket.uploaded.String(), g.value)
		}
	}
}

func TestBackupDeletesBeyondKeep(t *testing.T) {
	day := 24 * time.Hour
	bucket := &fakeBucket{}
	job, _ := newBackup(&fakeBackupStore{}, bucket, day, 2*day, 3*day)
	if err := job.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(bucket.objects) != 2 || !bucket.objects[0].CreatedAt.Equal(backupNow) || !bucket.objects[1].CreatedAt.Equal(backupNow.Add(-day)) {
		t.Errorf("kept %v, want the newest two", bucket.objects)
	}

	bucket = &fakeBucket{}
	job, _ = newBackup(&fakeBackupStore{}, bucket, day, 2*day, 3*day)
	job.Keep = 0
	if err := job.Run(context.Background()); err != nil || len(bucket.objects) != 4 {
		t.Errorf("Keep=0 left %d backups, %v; want all 4", len(bucket.objects), err)
	}

	bucket = &fakeBucket{deleteErr: errors.New("denied")}
	job, _ = newBackup(&fakeBackupStore{}, bucket, day, 2*day)
	if err := job.Run(context.Background()); err != nil {
		t.Errorf("a stored backup was reported as failed: %v", err)
	}
}

func TestFailedBackupStoresAndDeletesNothing(t *testing.T) {
	day := 24 * time.Hour
	boom := errors.New("connection lost")
	for name, tc := range map[string]struct {
		db     *fakeBackupStore
		bucket *fakeBucket
	}{
		"dump":   {&fakeBackupStore{body: "half", err: boom}, &fakeBucket{}},
		"upload": {&fakeBackupStore{body: strings.Repeat("x", 1<<20)}, &fakeBucket{uploadErr: boom}},
	} {
		job, _ := newBackup(tc.db, tc.bucket, day, 2*day, 3*day)
		if err := job.Run(context.Background()); !errors.Is(err, boom) {
			t.Errorf("%s: run = %v, want %v", name, err, boom)
		}
		if len(tc.bucket.objects) != 3 {
			t.Errorf("%s: bucket holds %v, want the 3 old backups", name, tc.bucket.objects)
		}
	}
}

func TestBackupSkipsWhileAnotherRuns(t *testing.T) {
	bucket := &fakeBucket{}
	job, _ := newBackup(&fakeBackupStore{err: store.ErrBackupRunning}, bucket)
	if err := job.Run(context.Background()); err != nil {
		t.Errorf("run = %v, want a skip", err)
	}
	if _, err := job.Create(context.Background()); !errors.Is(err, store.ErrBackupRunning) {
		t.Errorf("create = %v, want ErrBackupRunning", err)
	}
}

type fakePartitionStore struct {
	ahead int
	err   error
}

func (f *fakePartitionStore) EnsureReportPartitions(_ context.Context, _ time.Time, ahead int) (int, error) {
	f.ahead = ahead
	return 1, f.err
}

func TestPartitionsRun(t *testing.T) {
	db := &fakePartitionStore{}
	job := &Partitions{Store: db, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Now: time.Now}
	if err := job.Run(context.Background()); err != nil || db.ahead != partitionMonthsAhead {
		t.Errorf("run = %v with %d months ahead", err, db.ahead)
	}
	db.err = errors.New("down")
	if err := job.Run(context.Background()); !errors.Is(err, db.err) {
		t.Errorf("run = %v, want the store's error", err)
	}
}

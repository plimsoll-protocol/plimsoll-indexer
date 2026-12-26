package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/backup"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// backupTimeout bounds one backup. It reads from one database snapshot, which
// keeps Postgres from cleaning up dead rows while it is open.
const backupTimeout = 2 * time.Hour

type backupStore interface {
	WriteBackup(ctx context.Context, w io.Writer, info store.BackupInfo) (store.BackupSummary, error)
}

type backupBucket interface {
	Key(t time.Time) string
	List(ctx context.Context) ([]backup.Object, error)
	Upload(ctx context.Context, key string, r io.Reader) (int64, error)
	Delete(ctx context.Context, key string) error
}

type gauge interface {
	Set(value float64, labelValues ...string)
}

// Backup copies the database to object storage and deletes old copies.
type Backup struct {
	Store  backupStore
	Bucket backupBucket
	// Interval is how old the newest backup may get before Run takes another.
	// It is judged by what the bucket holds, so restarts and further instances
	// do not add backups.
	Interval time.Duration
	// Keep is how many backups stay in the bucket. Zero keeps all of them.
	Keep int
	// Version is recorded in each backup: it is the one that can restore it.
	Version string
	Log     *slog.Logger
	Now     func() time.Time
	// LastSuccess, when set, is given the Unix time of the newest backup.
	LastSuccess gauge
}

// Run takes a backup when one is due.
func (b *Backup) Run(ctx context.Context) error {
	stored, err := b.Bucket.List(ctx)
	if err != nil {
		return err
	}
	if len(stored) > 0 {
		b.recordSuccess(stored[0].CreatedAt)
		if b.Now().Sub(stored[0].CreatedAt) < b.Interval {
			return nil
		}
	}
	_, err = b.Create(ctx)
	if errors.Is(err, store.ErrBackupRunning) {
		b.Log.Info("backup skipped: another instance is taking one")
		return nil
	}
	return err
}

// Create takes a backup now, then deletes the ones beyond Keep. The archive is
// streamed, so it never has to fit in memory or on disk.
func (b *Backup) Create(ctx context.Context) (backup.Object, error) {
	ctx, cancel := context.WithTimeout(ctx, backupTimeout)
	defer cancel()
	start := b.Now().UTC().Truncate(time.Second)
	object := backup.Object{Key: b.Bucket.Key(start), CreatedAt: start}

	type dump struct {
		summary store.BackupSummary
		err     error
	}
	pr, pw := io.Pipe()
	dumped := make(chan dump, 1)
	go func() {
		summary, err := b.Store.WriteBackup(ctx, pw, store.BackupInfo{Version: b.Version, CreatedAt: start})
		if err != nil {
			err = fmt.Errorf("read database: %w", err)
		}
		// A failed dump must reach the upload as an error: a clean end would
		// store the truncated archive as a good backup.
		pw.CloseWithError(err)
		dumped <- dump{summary, err}
	}()
	size, err := b.Bucket.Upload(ctx, object.Key, pr)
	// Unblocks the dump when the upload gave up before reading all of it.
	_ = pr.CloseWithError(errors.New("upload ended"))
	d := <-dumped
	if err != nil {
		return backup.Object{}, fmt.Errorf("back up database: %w", err)
	}
	if d.err != nil {
		return backup.Object{}, fmt.Errorf("back up database: %w", d.err)
	}
	object.Size = size
	b.recordSuccess(start)
	b.Log.Info("database backed up", "key", object.Key, "bytes", size,
		"rows", d.summary.TotalRows(), "duration", b.Now().Sub(start).Round(time.Millisecond))

	// The backup is safe at this point; leftovers are retried after the next.
	if err := b.deleteOld(ctx); err != nil {
		b.Log.Warn("old backups not deleted", "err", err)
	}
	return object, nil
}

func (b *Backup) deleteOld(ctx context.Context) error {
	if b.Keep <= 0 {
		return nil
	}
	stored, err := b.Bucket.List(ctx)
	if err != nil {
		return err
	}
	for i := b.Keep; i < len(stored); i++ {
		if err := b.Bucket.Delete(ctx, stored[i].Key); err != nil {
			return err
		}
		b.Log.Info("deleted old backup", "key", stored[i].Key)
	}
	return nil
}

func (b *Backup) recordSuccess(at time.Time) {
	if b.LastSuccess != nil {
		b.LastSuccess.Set(float64(at.Unix()))
	}
}

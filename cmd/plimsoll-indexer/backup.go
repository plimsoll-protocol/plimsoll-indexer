package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/backup"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/buildinfo"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/secrets"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/worker"
)

// runBackupCommand takes one backup now, whatever the age of the last one.
func runBackupCommand(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	list := fs.Bool("list", false, "list the stored backups, newest first, instead of taking one")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := backupNow(ctx, *list, stdout); err != nil {
		fmt.Fprintln(stderr, "backup:", err)
		return 1
	}
	return 0
}

func backupNow(ctx context.Context, list bool, stdout io.Writer) error {
	cfg, bucket, err := loadBackupConfig(ctx)
	if err != nil {
		return err
	}
	if list {
		stored, err := bucket.List(ctx)
		if err != nil {
			return err
		}
		for _, o := range stored {
			fmt.Fprintf(stdout, "%s\t%d bytes\n", o.Key, o.Size)
		}
		return nil
	}
	db, err := openConfiguredStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	job := newBackupJob(cfg, db, bucket, newLogger(cfg.LogLevel).With("job", "backup"))
	object, err := job.Create(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "stored %s (%d bytes)\n", object.Key, object.Size)
	return nil
}

// runRestoreCommand replaces the database's contents with a stored backup.
func runRestoreCommand(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	key := fs.String("key", "", "object name of the backup, as printed by backup -list (default: the newest)")
	force := fs.Bool("force", false, "delete the rows a non-empty database holds")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := restoreBackup(ctx, *key, *force, stdout); err != nil {
		fmt.Fprintln(stderr, "restore:", err)
		if errors.Is(err, store.ErrNotEmpty) {
			fmt.Fprintln(stderr, "restore: nothing was changed; pass -force to delete what the database holds")
		}
		return 1
	}
	return 0
}

func restoreBackup(ctx context.Context, key string, force bool, stdout io.Writer) error {
	cfg, bucket, err := loadBackupConfig(ctx)
	if err != nil {
		return err
	}
	if key == "" {
		stored, err := bucket.List(ctx)
		if err != nil {
			return err
		}
		if len(stored) == 0 {
			return errors.New("the bucket holds no backups")
		}
		key = stored[0].Key
	}
	db, err := openConfiguredStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	archive, err := bucket.Open(ctx, key)
	if err != nil {
		return err
	}
	defer archive.Close()
	summary, err := db.RestoreBackup(ctx, archive, force)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	fmt.Fprintf(stdout, "restored %s: %d rows in %d tables, as of %s\n",
		key, summary.TotalRows(), len(summary.Rows), summary.CreatedAt.UTC().Format(time.RFC3339))

	// Reports of months this database had no partition for are in the default
	// one. The indexer would move them on its next start as well.
	partitions := &worker.Partitions{Store: db, Log: newLogger(cfg.LogLevel).With("job", "partitions"), Now: time.Now}
	if err := partitions.Run(ctx); err != nil {
		return fmt.Errorf("the backup is restored, but: %w", err)
	}
	return nil
}

func loadBackupConfig(ctx context.Context) (config.Config, *backup.Bucket, error) {
	cfg, err := config.Load()
	if err != nil {
		return cfg, nil, fmt.Errorf("invalid configuration: %w", err)
	}
	if !cfg.Backup.Enabled() {
		return cfg, nil, errors.New("BACKUP_S3_BUCKET is not set")
	}
	bucket, err := newBackupBucket(ctx, cfg)
	return cfg, bucket, err
}

func newBackupBucket(ctx context.Context, cfg config.Config) (*backup.Bucket, error) {
	b := cfg.Backup
	return backup.NewBucket(ctx, backup.Options{
		Bucket: b.Bucket, Endpoint: b.Endpoint, Region: b.Region, Prefix: b.Prefix,
		PathStyle: b.PathStyle, AccessKeyID: b.AccessKeyID, SecretAccessKey: b.SecretAccessKey,
	})
}

func newBackupJob(cfg config.Config, db *store.Store, bucket *backup.Bucket, log *slog.Logger) *worker.Backup {
	return &worker.Backup{
		Store:    db,
		Bucket:   bucket,
		Interval: cfg.Backup.Interval,
		Keep:     cfg.Backup.Keep,
		Version:  buildinfo.Get().Version,
		Log:      log,
		Now:      time.Now,
	}
}

// openConfiguredStore opens the database the way the server does, with the
// password from the secrets backend when one is configured.
func openConfiguredStore(ctx context.Context, cfg config.Config) (*store.Store, error) {
	provider, err := secrets.New(ctx, cfg.SecretsProvider)
	if err != nil {
		return nil, err
	}
	defer provider.Close()
	if err := cfg.ResolveSecrets(ctx, provider); err != nil {
		return nil, fmt.Errorf("resolve secrets: %w", err)
	}
	return store.OpenWithPassword(ctx, cfg.DatabaseURL, cfg.DatabasePassword)
}

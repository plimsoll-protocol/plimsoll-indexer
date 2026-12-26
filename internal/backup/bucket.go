// Package backup stores database backups in S3-compatible object storage.
package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	// partSize is how much of a backup is held in memory and sent at once. S3
	// takes at most 10,000 parts, so one backup can reach about 156 GiB.
	partSize = 16 << 20

	// abortTimeout bounds cleaning up after a failed upload.
	abortTimeout = 30 * time.Second

	keyTimeLayout = "20060102T150405Z"
)

// keyPattern matches the object names Key returns, without the prefix. Other
// objects in the bucket are never listed, and so never deleted.
var keyPattern = regexp.MustCompile(`^plimsoll-([0-9]{8}T[0-9]{6}Z)\.tar\.gz$`)

// Options locate a bucket.
type Options struct {
	Bucket          string
	Endpoint        string // empty for AWS
	Region          string
	Prefix          string
	PathStyle       bool
	AccessKeyID     string // empty for the AWS SDK's default credentials
	SecretAccessKey string
}

// Object is one stored backup.
type Object struct {
	Key       string
	CreatedAt time.Time
	Size      int64
}

// Bucket is the place backups are kept.
type Bucket struct {
	client *s3.Client
	name   string
	prefix string
	part   int
}

// NewBucket prepares access to a bucket. It makes no request to it.
func NewBucket(ctx context.Context, o Options) (*Bucket, error) {
	load := []func(*awsconfig.LoadOptions) error{awsconfig.WithRegion(o.Region)}
	if o.AccessKeyID != "" {
		load = append(load, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(o.AccessKeyID, o.SecretAccessKey, "")))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, load...)
	if err != nil {
		return nil, fmt.Errorf("load S3 configuration: %w", err)
	}
	client := s3.NewFromConfig(cfg, func(so *s3.Options) {
		so.UsePathStyle = o.PathStyle
		if o.Endpoint != "" {
			so.BaseEndpoint = aws.String(o.Endpoint)
		}
		// The SDK's default checksum trailers are an AWS extension that other
		// S3 implementations reject.
		so.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		so.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	return &Bucket{client: client, name: o.Bucket, prefix: o.Prefix, part: partSize}, nil
}

// Key is the object name of a backup taken at t.
func (b *Bucket) Key(t time.Time) string {
	return b.prefix + "plimsoll-" + t.UTC().Format(keyTimeLayout) + ".tar.gz"
}

// List returns the stored backups, newest first.
func (b *Bucket) List(ctx context.Context) ([]Object, error) {
	var out []Object
	pages := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(b.name),
		Prefix: aws.String(b.prefix + "plimsoll-"),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list backups in %s: %w", b.name, err)
		}
		for _, o := range page.Contents {
			key := aws.ToString(o.Key)
			m := keyPattern.FindStringSubmatch(strings.TrimPrefix(key, b.prefix))
			if m == nil {
				continue
			}
			at, err := time.Parse(keyTimeLayout, m[1])
			if err != nil {
				continue // Matches the pattern but is no date, so not ours.
			}
			out = append(out, Object{Key: key, CreatedAt: at, Size: aws.ToInt64(o.Size)})
		}
	}
	slices.SortFunc(out, func(a, b Object) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return out, nil
}

// Upload stores everything r yields under key and returns its size. The object
// appears only once r ended with io.EOF and all of it arrived; any other error
// from r abandons the upload.
func (b *Bucket) Upload(ctx context.Context, key string, r io.Reader) (int64, error) {
	buf := make([]byte, b.part)
	n, last, err := fill(r, buf)
	if err != nil {
		return 0, fmt.Errorf("upload %s: %w", key, err)
	}
	if last {
		if _, err := b.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(b.name), Key: aws.String(key), Body: bytes.NewReader(buf[:n]),
			ContentType: aws.String("application/gzip"),
		}); err != nil {
			return 0, fmt.Errorf("upload %s: %w", key, err)
		}
		return int64(n), nil
	}

	created, err := b.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(b.name), Key: aws.String(key), ContentType: aws.String("application/gzip"),
	})
	if err != nil {
		return 0, fmt.Errorf("start upload of %s: %w", key, err)
	}
	size, err := b.uploadParts(ctx, key, created.UploadId, r, buf, n)
	if err != nil {
		// Parts of an unfinished upload are stored, and billed, until it is
		// aborted, also when ctx is what ended it.
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
		defer cancel()
		_, abortErr := b.client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
			Bucket: aws.String(b.name), Key: aws.String(key), UploadId: created.UploadId,
		})
		if abortErr != nil {
			abortErr = fmt.Errorf("abort upload: %w", abortErr)
		}
		return 0, fmt.Errorf("upload %s: %w", key, errors.Join(err, abortErr))
	}
	return size, nil
}

// uploadParts sends the first n bytes of buf and then the rest of r.
func (b *Bucket) uploadParts(ctx context.Context, key string, id *string, r io.Reader, buf []byte, n int) (int64, error) {
	var parts []types.CompletedPart
	var size int64
	last := false
	for number := int32(1); ; number++ {
		out, err := b.client.UploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(b.name), Key: aws.String(key), UploadId: id,
			PartNumber: aws.Int32(number), Body: bytes.NewReader(buf[:n]),
		})
		if err != nil {
			return 0, fmt.Errorf("part %d: %w", number, err)
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(number)})
		size += int64(n)
		if last {
			break
		}
		if n, last, err = fill(r, buf); err != nil {
			return 0, err
		}
		if n == 0 {
			break
		}
	}
	if _, err := b.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(b.name), Key: aws.String(key), UploadId: id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}); err != nil {
		return 0, fmt.Errorf("complete: %w", err)
	}
	return size, nil
}

// fill reads until buf is full or r ends, which last reports. Only a plain
// io.EOF is an end: io.ReadFull would make a source that broke off with
// io.ErrUnexpectedEOF look like one that finished.
func fill(r io.Reader, buf []byte) (n int, last bool, err error) {
	for n < len(buf) {
		m, err := r.Read(buf[n:])
		n += m
		if err == io.EOF {
			return n, true, nil
		}
		if err != nil {
			return n, false, err
		}
	}
	return n, false, nil
}

// Open reads a stored backup. The caller closes it.
func (b *Bucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(key)})
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", key, err)
	}
	return out.Body, nil
}

// Delete removes a stored backup.
func (b *Bucket) Delete(ctx context.Context, key string) error {
	if _, err := b.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(b.name), Key: aws.String(key),
	}); err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}
	return nil
}

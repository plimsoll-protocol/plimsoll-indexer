package backup

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 is the part of the S3 protocol Bucket uses, with path-style URLs.
type fakeS3 struct {
	mu       sync.Mutex
	objects  map[string][]byte
	parts    map[string][]byte // "key#number"
	requests []string
	failPart bool
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	q := r.URL.Query()
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/backups"), "/")
	body, _ := io.ReadAll(r.Body)
	op := r.Method
	switch {
	case q.Has("uploads"):
		op = "create"
	case q.Has("partNumber"):
		op = "part"
	case q.Has("uploadId") && r.Method == http.MethodPost:
		op = "complete"
	case q.Has("uploadId") && r.Method == http.MethodDelete:
		op = "abort"
	case q.Has("list-type"):
		op = "list"
	}
	f.requests = append(f.requests, op)
	if !strings.Contains(r.Header.Get("Authorization"), "Credential=id/") {
		http.Error(w, "unsigned", http.StatusForbidden)
		return
	}
	if r.Header.Get("X-Amz-Trailer") != "" {
		http.Error(w, "checksum trailers are not supported", http.StatusNotImplemented)
		return
	}
	switch op {
	case "create":
		fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
	case "part":
		if f.failPart && q.Get("partNumber") == "2" {
			http.Error(w, "no", http.StatusForbidden)
			return
		}
		f.parts[key+"#"+q.Get("partNumber")] = body
		w.Header().Set("ETag", `"`+q.Get("partNumber")+`"`)
	case "complete":
		var done struct {
			Part []struct{ PartNumber, ETag string }
		}
		if err := xml.Unmarshal(body, &done); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var whole []byte
		for _, p := range done.Part {
			whole = append(whole, f.parts[key+"#"+p.PartNumber]...)
		}
		f.objects[key] = whole
		fmt.Fprint(w, `<CompleteMultipartUploadResult/>`)
	case "abort":
		clear(f.parts)
		w.WriteHeader(http.StatusNoContent)
	case "list":
		// One object per page, so paging is exercised.
		var keys []string
		for k := range f.objects {
			if strings.HasPrefix(k, q.Get("prefix")) && k > q.Get("continuation-token") {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		fmt.Fprint(w, `<ListBucketResult>`)
		if len(keys) > 0 {
			fmt.Fprintf(w, `<IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken><Contents><Key>%s</Key><Size>%d</Size></Contents>`,
				len(keys) > 1, keys[0], keys[0], len(f.objects[keys[0]]))
		}
		fmt.Fprint(w, `</ListBucketResult>`)
	case http.MethodPut:
		f.objects[key] = body
	case http.MethodGet:
		data, ok := f.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
	case http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	}
}

func newTestBucket(t *testing.T) (*Bucket, *fakeS3) {
	t.Helper()
	fake := &fakeS3{objects: map[string][]byte{}, parts: map[string][]byte{}}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	b, err := NewBucket(context.Background(), Options{
		Bucket: "backups", Endpoint: srv.URL, Region: "us-east-1", Prefix: "db/",
		PathStyle: true, AccessKeyID: "id", SecretAccessKey: "secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	b.part = 8
	return b, fake
}

func TestUploadDownload(t *testing.T) {
	for _, size := range []int{0, 1, 7, 8, 9, 16, 30} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			b, fake := newTestBucket(t)
			want := bytes.Repeat([]byte("abcde"), 10)[:size]
			n, err := b.Upload(context.Background(), "db/x", bytes.NewReader(want))
			if err != nil || n != int64(size) {
				t.Fatalf("upload = %d, %v", n, err)
			}
			if size < 8 && !slices.Equal(fake.requests, []string{"PUT"}) {
				t.Errorf("requests %v, want a single PUT", fake.requests)
			}
			r, err := b.Open(context.Background(), "db/x")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if got, err := io.ReadAll(r); err != nil || !bytes.Equal(got, want) {
				t.Errorf("downloaded %q, %v; want %q", got, err, want)
			}
		})
	}
}

// A source that breaks off must never leave an object that looks complete,
// io.ErrUnexpectedEOF in particular.
func TestUploadAbandonsABrokenSource(t *testing.T) {
	for _, size := range []int{3, 20} {
		b, fake := newTestBucket(t)
		source := io.MultiReader(strings.NewReader(strings.Repeat("a", size)), brokenReader{})
		if _, err := b.Upload(context.Background(), "db/x", source); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%d bytes: upload = %v, want the source's error", size, err)
		}
		if len(fake.objects) != 0 || len(fake.parts) != 0 {
			t.Errorf("%d bytes: left %d objects and %d parts", size, len(fake.objects), len(fake.parts))
		}
	}
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestUploadAbortsWhenAPartFails(t *testing.T) {
	b, fake := newTestBucket(t)
	fake.failPart = true
	if _, err := b.Upload(context.Background(), "db/x", strings.NewReader(strings.Repeat("a", 30))); err == nil {
		t.Fatal("upload succeeded")
	}
	if fake.requests[len(fake.requests)-1] != "abort" || len(fake.objects) != 0 {
		t.Errorf("requests %v, objects %d; want an abort and no object", fake.requests, len(fake.objects))
	}
}

func TestListReturnsOwnBackupsNewestFirst(t *testing.T) {
	b, fake := newTestBucket(t)
	older := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	newer := older.Add(24 * time.Hour)
	for _, key := range []string{
		b.Key(older), b.Key(newer), "db/plimsoll-notes.txt", "db/plimsoll-20261399T000000Z.tar.gz",
		"db/plimsoll-20261219T030000Z.tar.gz.bak", "other/plimsoll-20261219T030000Z.tar.gz",
	} {
		fake.objects[key] = []byte("12345")
	}
	got, err := b.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []Object{{Key: b.Key(newer), CreatedAt: newer, Size: 5}, {Key: b.Key(older), CreatedAt: older, Size: 5}}
	if !slices.Equal(got, want) {
		t.Errorf("list = %+v, want %+v", got, want)
	}
	if err := b.Delete(context.Background(), b.Key(older)); err != nil {
		t.Fatal(err)
	}
	if got, err := b.List(context.Background()); err != nil || len(got) != 1 {
		t.Errorf("after delete: %+v, %v", got, err)
	}
}

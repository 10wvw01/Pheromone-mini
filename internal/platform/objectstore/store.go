package objectstore

import (
	"bytes"
	"context"
	"errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"io"
	"io/fs"
	"os"
)

type Store struct{ client *minio.Client }

func New(ctx context.Context, init bool) (Store, error) {
	m, e := minio.New(os.Getenv("MINIO_ENDPOINT"), &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("MINIO_ROOT_USER"), os.Getenv("MINIO_ROOT_PASSWORD"), ""), Region: "us-east-1"})
	if e != nil {
		return Store{}, e
	}
	if init {
		for _, b := range []string{"task-artifacts", "event-task-groups"} {
			ok, e := m.BucketExists(ctx, b)
			if e != nil {
				return Store{}, e
			}
			if !ok {
				if e = m.MakeBucket(ctx, b, minio.MakeBucketOptions{}); e != nil {
					return Store{}, e
				}
			}
		}
	}
	return Store{m}, nil
}
func (s Store) Put(ctx context.Context, b, k string, data []byte) error {
	_, e := s.client.PutObject(ctx, b, k, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	return e
}
func (s Store) Get(ctx context.Context, b, k string) ([]byte, error) {
	o, e := s.client.GetObject(ctx, b, k, minio.GetObjectOptions{})
	if e != nil {
		return nil, e
	}
	defer o.Close()
	data, e := io.ReadAll(io.LimitReader(o, 128<<20+1))
	if minio.ToErrorResponse(e).Code == "NoSuchKey" {
		return nil, fs.ErrNotExist
	}
	if len(data) > 128<<20 {
		return nil, errors.New("oversize")
	}
	return data, e
}
func (s Store) List(ctx context.Context, b string) (keys []string, err error) {
	for o := range s.client.ListObjects(ctx, b, minio.ListObjectsOptions{Recursive: true}) {
		if o.Err != nil {
			return nil, o.Err
		}
		keys = append(keys, o.Key)
	}
	return
}

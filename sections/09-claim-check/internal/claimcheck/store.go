package claimcheck

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const (
	Topic  = "return-requests"
	Bucket = "returns"
)

type Reference struct {
	ReturnID    string `json:"returnId"`
	S3Key       string `json:"s3Key"`
	ContentType string `json:"contentType"`
	Size        int    `json:"size"`
}

func Marshal(v any) []byte { b, _ := json.Marshal(v); return b }
func Unmarshal(b []byte) (Reference, error) {
	var r Reference
	err := json.Unmarshal(b, &r)
	return r, err
}

// NewClient builds a MinIO client pointing at the docker-compose minio service.
// Endpoint and credentials can be overridden via env vars.
func NewClient() (*minio.Client, error) {
	endpoint := getenv("MINIO_ENDPOINT", "localhost:9000")
	access := getenv("MINIO_ACCESS_KEY", "minioadmin")
	secret := getenv("MINIO_SECRET_KEY", "minioadmin")
	return minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(access, secret, ""),
		Secure: false,
	})
}

func EnsureBucket(ctx context.Context, c *minio.Client, bucket string) error {
	ok, err := c.BucketExists(ctx, bucket)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	return c.MakeBucket(ctx, bucket, minio.MakeBucketOptions{})
}

func Upload(ctx context.Context, c *minio.Client, bucket, key string, data []byte, contentType string) error {
	_, err := c.PutObject(ctx, bucket, key, bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: contentType})
	return err
}

func Download(ctx context.Context, c *minio.Client, bucket, key string) ([]byte, error) {
	obj, err := c.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	return io.ReadAll(obj)
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

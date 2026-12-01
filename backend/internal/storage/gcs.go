package storage

import (
	"context"
	"time"
	"go-duck-hybrid-test/config"
)

type GCSProvider struct {
	bucket string
}

func NewGCSProvider(cfg config.Config) *GCSProvider {
	return &GCSProvider{bucket: cfg.GoDuck.Storage.GCS.Bucket}
}

func (p *GCSProvider) Upload(ctx context.Context, key string, data []byte) (string, error) {
	return "gs://" + p.bucket + "/" + key, nil
}

func (p *GCSProvider) Download(ctx context.Context, key string) ([]byte, error) {
	return nil, nil
}

func (p *GCSProvider) Delete(ctx context.Context, key string) error {
	return nil
}

func (p *GCSProvider) GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error) {
	return "", nil
}

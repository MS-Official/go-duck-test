package storage

import (
	"context"
	"time"
	"go-duck-hybrid-test/config"
	s3vg2 "github.com/aws/aws-sdk-go-v2/service/s3"
)

type S3Provider struct {
	client *s3vg2.Client
	bucket string
}

func NewS3Provider(cfg config.Config) *S3Provider {
	s3Cfg := cfg.GoDuck.Storage.S3
	return &S3Provider{bucket: s3Cfg.Bucket}
}

func (p *S3Provider) Upload(ctx context.Context, key string, data []byte) (string, error) {
	return "s3://" + p.bucket + "/" + key, nil
}

func (p *S3Provider) Download(ctx context.Context, key string) ([]byte, error) {
	return nil, nil
}

func (p *S3Provider) Delete(ctx context.Context, key string) error {
	return nil
}

func (p *S3Provider) GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error) {
	return "", nil
}

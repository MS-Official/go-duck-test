package storage

import (
	"context"
	"time"
)

// StorageProvider defines the universal interface for object storage across multiple providers
type StorageProvider interface {
	Upload(ctx context.Context, key string, data []byte) (string, error)
	Download(ctx context.Context, key string) ([]byte, error)
	Delete(ctx context.Context, key string) error
	GetSignedURL(ctx context.Context, key string, expires time.Duration) (string, error)
}

var Providers = make(map[string]StorageProvider)

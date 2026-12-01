package migrations

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
	"gorm.io/gorm"
)

// Global migrations embed filesystem
//go:embed sql/*.sql
var embedMigrations embed.FS

// migrationTableName is the user-facing name of Goose's version tracking table.
const migrationTableName = "database_changelog"

// backgroundMigrationTimeout bounds migrations started off the request path
// (master schema, and any caller that supplies no deadline of its own).
//
// Sized above Goose's own session-lock wait budget, which is a 5s probe with a
// failure threshold of 60 -- five minutes -- so a pod waiting on another pod's
// in-flight migration is not cut off before the lock can be acquired. Callers on
// the request path pass a shorter context deliberately; see siloMigrationTimeout
// in the tenant middleware.
const backgroundMigrationTimeout = 10 * time.Minute

// newProvider builds an isolated Goose provider for a single database.
//
// This deliberately avoids goose.SetDialect / SetTableName / SetBaseFS. Those
// mutate package-level globals, so migrating several silos concurrently races
// on shared state. A Provider carries its own configuration instead.
//
// WithSessionLocker makes Goose hold a PostgreSQL advisory lock for the
// duration of the run. Advisory locks are scoped to a database, so each tenant
// silo locks independently while every pod targeting the *same* silo is
// serialised. That is what stops N replicas applying the same migration at once.
func newProvider(sqlDB *sql.DB) (*goose.Provider, error) {
	sub, err := fs.Sub(embedMigrations, "sql")
	if err != nil {
		return nil, fmt.Errorf("failed to open embedded migrations: %w", err)
	}

	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return nil, fmt.Errorf("failed to build migration locker: %w", err)
	}

	return goose.NewProvider(goose.DialectPostgres, sqlDB, sub,
		goose.WithTableName(migrationTableName),
		goose.WithSessionLocker(locker),
		// Preserves the previous WithAllowMissing() behaviour: migrations from
		// parallel branches may land out of order.
		goose.WithAllowOutofOrder(true),
	)
}

// runMigrations applies all pending migrations against a single database.
//
// NOTE: never call provider.Close() here. It closes the *sql.DB that was passed
// in, which for a tenant silo is a live connection pool owned by the caller.
func runMigrations(ctx context.Context, sqlDB *sql.DB, label string) error {
	provider, err := newProvider(sqlDB)
	if err != nil {
		// An empty migration set is a legitimate no-op, not a failure. Callers
		// fail closed on error, so treating this as fatal would take every silo
		// offline for an infrastructure-only build that ships no SQL.
		if errors.Is(err, goose.ErrNoMigrations) {
			return nil
		}
		return err
	}

	// No explicit HasPending check here: provider.Up already short-circuits on
	// it internally, so calling it first would double the connection checkouts
	// and changelog scans on every cold connect.
	//
	// The caller owns the deadline. Bounding it again here would silently cap
	// how long a pod waits for another pod's in-flight migration.
	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("goose up failed for %s: %w", label, err)
	}
	if len(results) > 0 {
		fmt.Printf("Applied %d migration(s) to %s\n", len(results), label)
	}
	return nil
}

// RunGoNativeMigrations performs idempotent schema updates on the master
// database and maintains the database_changelog version table.
func RunGoNativeMigrations(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("failed to get sql.DB: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), backgroundMigrationTimeout)
	defer cancel()
	return runMigrations(ctx, sqlDB, "master")
}

// EnsureTenantSchema brings a tenant silo up to the embedded migration version.
//
// Safe to call concurrently from multiple goroutines and multiple pods: Goose
// holds a per-database advisory lock while applying, and the call returns
// immediately when the silo is already current.
func EnsureTenantSchema(ctx context.Context, db *gorm.DB, label string) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("failed to get sql.DB for %s: %w", label, err)
	}
	return runMigrations(ctx, sqlDB, label)
}

// RunGoNativeMigrationsForTenant runs migrations for a specific tenant DB.
//
// No longer called by generated code -- retained so custom code in files marked
// with @go-duck-preserve keeps compiling. Prefer EnsureTenantSchema, which lets
// the caller own the deadline instead of inventing one here.
func RunGoNativeMigrationsForTenant(db *gorm.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), backgroundMigrationTimeout)
	defer cancel()
	return EnsureTenantSchema(ctx, db, "tenant")
}

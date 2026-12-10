package store

import (
	"context"
	"errors"
	"time"

	"github.com/supabase-community/go-realtime/internal/tenant"
)

var ErrNotFound = errors.New("tenant not found")

type FeatureFlag struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	Enabled    bool      `json:"enabled"`
	InsertedAt time.Time `json:"inserted_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type QueryResult struct {
	Columns []string
	Rows    [][]any
}

type Store interface {
	Migrate(context.Context) error
	List(context.Context) ([]tenant.Tenant, error)
	Get(context.Context, string) (tenant.Tenant, error)
	Upsert(context.Context, string, tenant.Upsert) (tenant.Tenant, bool, error)
	UpdateMigrationsRan(context.Context, string, int) error
	Delete(context.Context, string) error
	ListFeatureFlags(context.Context) ([]FeatureFlag, error)
	UpsertFeatureFlag(context.Context, string, bool) (FeatureFlag, error)
	DeleteFeatureFlag(context.Context, string) error
	ReadOnlyQuery(context.Context, string, int) (QueryResult, error)
	Ping(context.Context) error
	Close()
}

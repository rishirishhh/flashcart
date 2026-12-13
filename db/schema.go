package db

import (
	"context"
	"embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed init/*.sql
var schema embed.FS

// Setup also applies additive tables to an existing local database.
func Setup(ctx context.Context, pool *pgxpool.Pool) error {
	entries, err := schema.ReadDir("init")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		sql, err := schema.ReadFile("init/" + entry.Name())
		if err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("apply %s: %w", entry.Name(), err)
		}
	}
	return nil
}

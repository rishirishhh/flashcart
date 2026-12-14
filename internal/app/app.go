// Package app provides the database and shutdown lifecycle shared by the three commands.
package app

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Main(run func(context.Context, *pgxpool.Pool) error) {
	if err := start(run); err != nil {
		log.Fatal(err)
	}
}

func start(run func(context.Context, *pgxpool.Pool) error) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	databaseURL := Env("DATABASE_URL", "postgres://flashcart:flashcart_local@localhost:5432/flashcart?sslmode=disable")
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(startup, databaseURL)
	if err != nil {
		return fmt.Errorf("database config: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(startup); err != nil {
		return fmt.Errorf("connect database: %w", err)
	}
	cancel()
	return run(ctx, pool)
}

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

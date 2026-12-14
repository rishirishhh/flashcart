package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"flashcart/db"
	"flashcart/internal/api"
	"flashcart/internal/app"
	"flashcart/internal/orders"
	"flashcart/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() { app.Main(run) }

func run(ctx context.Context, pool *pgxpool.Pool) error {
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := db.Setup(startup, pool); err != nil {
		return err
	}
	cancel()
	store := orders.NewStore(pool)
	address := app.Env("HTTP_ADDR", "127.0.0.1:8080")
	server := &http.Server{
		Addr: address, Handler: telemetry.Handler(api.NewHandler(store), pool), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}

	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	log.Printf("Flashcart API listening on %s", address)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

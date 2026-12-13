package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"flashcart/db"
	"flashcart/internal/api"
	"flashcart/internal/messaging"
	"flashcart/internal/orders"
	"flashcart/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	databaseURL := env("DATABASE_URL", "postgres://flashcart:flashcart_local@localhost:5432/flashcart?sslmode=disable")
	broker := env("KAFKA_BROKER", "localhost:9092")
	topic := env("KAFKA_TOPIC", "flashcart.orders.v1")
	address := env("HTTP_ADDR", "127.0.0.1:8080")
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
	if err := db.Setup(startup, pool); err != nil {
		return err
	}
	if err := messaging.EnsureTopic(startup, broker, topic); err != nil {
		return fmt.Errorf("prepare Kafka: %w", err)
	}
	cancel()
	store := orders.NewStore(pool)
	transport := &kafka.Transport{DialTimeout: 5 * time.Second}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		BatchSize: 1, MaxAttempts: 1, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, Transport: transport,
	}
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: topic, GroupID: env("KAFKA_GROUP", "flashcart-inventory-v1"),
		StartOffset: kafka.FirstOffset, CommitInterval: 0, MinBytes: 1, MaxBytes: 1e6,
	})
	defer reader.Close()
	server := &http.Server{
		Addr: address, Handler: telemetry.Handler(api.NewHandler(store), pool), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	results := make(chan error, 3)
	go func() { results <- messaging.Publish(ctx, store, writer) }()
	go func() { results <- messaging.Consume(ctx, store, reader) }()
	go func() { results <- server.ListenAndServe() }()
	log.Printf("Flashcart API listening on %s", address)
	var result error
	remaining := 3
	select {
	case <-ctx.Done():
	case result = <-results:
		remaining--
	}
	if errors.Is(result, http.ErrServerClosed) {
		result = nil
	}
	stop() // Cancel both background loops before closing their shared resources.
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		result = errors.Join(result, err)
	}
	cancelShutdown()
	for i := 0; i < remaining; i++ {
		if err := <-results; err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, context.Canceled) {
			result = errors.Join(result, err)
		}
	}
	return result
}
func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

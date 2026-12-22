package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"flashcart/internal/app"
	"flashcart/internal/messaging"
	"flashcart/internal/orders"
	"flashcart/internal/telemetry"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
)

func main() { app.Main(run) }

func run(ctx context.Context, pool *pgxpool.Pool) error {
	broker := app.Env("KAFKA_BROKER", "localhost:9092")
	topic := app.Env("KAFKA_TOPIC", "flashcart.orders.v1")
	commitInterval := app.Env("KAFKA_COMMIT_INTERVAL", "0")

	kafkaCommitInterval, err := time.ParseDuration(commitInterval)
	if err != nil {
		return fmt.Errorf("invalid KAFKA_COMMIT_INTERVAL %q: %w", commitInterval, err)
	}

	if kafkaCommitInterval < 0 {
		return fmt.Errorf(
			"KAFKA_COMMIT_INTERVAL must be non-negative, got %s",
			kafkaCommitInterval,
		)
	}

	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = messaging.EnsureTopic(startup, broker, topic)
	cancel()
	if err != nil {
		return err
	}
	store := orders.NewStore(pool)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: topic, GroupID: app.Env("KAFKA_GROUP", "flashcart-inventory-v1"),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1e6,
		CommitInterval: kafkaCommitInterval,
		ErrorLogger:    log.Default(),
	})
	defer reader.Close()

	registry := prometheus.NewRegistry()
	metrics := telemetry.NewConsumerMetrics(registry, kafkaCommitInterval)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	server := &http.Server{
		Addr:              app.Env("CONSUMER_METRICS_ADDR", "127.0.0.1:9091"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		err := server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		defer server.Close()
		return messaging.Consume(ctx, store, reader, metrics)
	})
	log.Printf("Consuming %s group=%s metrics=%s/metrics Commit Interval=%s", topic, reader.Config().GroupID, server.Addr, kafkaCommitInterval)
	return group.Wait()
}

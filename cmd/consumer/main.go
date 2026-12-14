package main

import (
	"context"
	"log"
	"time"

	"flashcart/internal/app"
	"flashcart/internal/messaging"
	"flashcart/internal/orders"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func main() { app.Main(run) }

func run(ctx context.Context, pool *pgxpool.Pool) error {
	broker := app.Env("KAFKA_BROKER", "localhost:9092")
	topic := app.Env("KAFKA_TOPIC", "flashcart.orders.v1")
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := messaging.EnsureTopic(startup, broker, topic)
	cancel()
	if err != nil {
		return err
	}
	store := orders.NewStore(pool)
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker}, Topic: topic, GroupID: app.Env("KAFKA_GROUP", "flashcart-inventory-v1"),
		StartOffset: kafka.FirstOffset, CommitInterval: 0, MinBytes: 1, MaxBytes: 1e6,
	})
	defer reader.Close()
	log.Printf("Consuming %s group=%s", topic, reader.Config().GroupID)
	return messaging.Consume(ctx, store, reader)
}

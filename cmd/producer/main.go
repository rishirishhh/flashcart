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
	transport := &kafka.Transport{DialTimeout: 5 * time.Second}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{
		Addr: kafka.TCP(broker), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		BatchSize: 100, BatchTimeout: 5 * time.Millisecond, MaxAttempts: 1, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, Transport: transport,
	}
	defer writer.Close()
	log.Printf("Publishing pending orders to %s", topic)
	return messaging.Publish(ctx, store, writer)
}

package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	"flashcart/internal/events"
	"flashcart/internal/orders"
	"flashcart/internal/telemetry"

	"github.com/segmentio/kafka-go"
)

// EnsureTopic makes the local app runnable without manual Kafka CLI setup.
func EnsureTopic(ctx context.Context, broker, topic string) error {
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	admin, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer admin.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = admin.SetDeadline(deadline)
	}
	err = admin.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 3, ReplicationFactor: 1})
	if errors.Is(err, kafka.TopicAlreadyExists) {
		return nil
	}
	return err
}

func Publish(ctx context.Context, store *orders.Store, writer *kafka.Writer) error {
	for ctx.Err() == nil {
		published, err := publishBatch(ctx, store, writer)

		if err != nil && ctx.Err() == nil {
			log.Printf("Publishing will retry: %v", err)
		}

		if published && err == nil {
			continue
		}

		if !wait(ctx, 500*time.Millisecond) {
			break
		}
	}

	return nil
}

func publishBatch(ctx context.Context, store *orders.Store, writer *kafka.Writer) (bool, error) {
	batchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	batch, err := store.Unpublished(batchCtx)
	cancel()

	if err != nil {
		return false, err
	}

	if len(batch) == 0 {
		return false, nil
	}

	messages := make([]kafka.Message, 0, len(batch))
	orderIDs := make([]string, 0, len(batch))
	for _, event := range batch {
		payload, err := json.Marshal(event)
		if err != nil {
			return false, err
		}

		messages = append(messages, kafka.Message{
			Key:   []byte(event.Data.OrderID),
			Value: payload,
		})

		orderIDs = append(orderIDs, event.Data.OrderID)
	}

	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = writer.WriteMessages(sendCtx, messages...)
	cancel()

	if err != nil {
		return false, err
	}

	saveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = store.MarkBulkPublished(saveCtx, orderIDs)
	cancel()

	if err != nil {
		return false, err
	}

	return true, nil
}

func Consume(ctx context.Context, store *orders.Store, reader *kafka.Reader, metrics *telemetry.ConsumerMetrics) error {
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read order event: %w", err)
		}
		var event events.OrderPlaced
		if err := json.Unmarshal(message.Value, &event); err != nil {
			return fmt.Errorf("decode order event: %w", err)
		}
		if err := event.Validate(); err != nil {
			return err
		}
		// Retry this record rather than reading ahead and committing past failed work.
		for {
			processCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			start := time.Now()
			err = store.Process(processCtx, event)
			metrics.ProcessingDuration.Observe(time.Since(start).Seconds())
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("Order %s will retry: %v", event.Data.OrderID, err)
			if !wait(ctx, time.Second) {
				return nil
			}
			metrics.ProcessingRetries.Inc()
		}
		metrics.MessagesTotal.Inc()
		for {
			commitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			start := time.Now()
			err = reader.CommitMessages(commitCtx, message)
			metrics.CommitDuration.Observe(time.Since(start).Seconds())
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("Order checkpoint will retry: %v", err)
			if !wait(ctx, time.Second) {
				return nil
			}
			metrics.CommitRetries.Inc()
		}
	}
}

func fetchBatch(ctx context.Context, reader *kafka.Reader, batchSize int, batchTimeout time.Duration) ([]kafka.Message, error) {
	if batchSize <= 0 || batchTimeout <= 0 {
		return nil, fmt.Errorf("invalid batch configuration")
	}

	messages := make([]kafka.Message, 0, batchSize)

	// Wait for the first message
	first, err := reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}

	messages = append(messages, first)

	// starting the batching timer
	batchCtx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()

	// Collecting remaining messages.
	for len(messages) < batchSize {
		if batchCtx.Err() != nil {
			break
		}

		message, err := reader.FetchMessage(batchCtx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}

			if errors.Is(err, context.DeadlineExceeded) {
				break
			}

			return nil, err
		}

		messages = append(messages, message)
	}

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	return messages, nil
}
func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

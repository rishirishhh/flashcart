package orders

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"flashcart/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOrderLifecycle(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run database integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := "orders_test_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := db.Setup(ctx, pool); err != nil {
		t.Fatal(err)
	}
	store := NewStore(pool)
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing order returned %v", err)
	}
	if _, err := store.Create(ctx, "keyboard", 0); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, "unknown", 1); !errors.Is(err, ErrProductNotFound) {
		t.Fatal(err)
	}
	first, err := store.Create(ctx, "keyboard", 2)
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != "pending" {
		t.Fatal(first)
	}
	batch, err := store.Unpublished(ctx)
	if err != nil || len(batch) != 1 {
		t.Fatalf("%v %v", batch, err)
	}
	// A failure saving final status must roll back the stock deduction too.
	if _, err := pool.Exec(ctx, `ALTER TABLE orders ADD CONSTRAINT test_failure CHECK(status <> 'reserved')`); err != nil {
		t.Fatal(err)
	}
	if err := store.Process(ctx, batch[0]); err == nil {
		t.Fatal("expected transaction failure")
	}
	items, _ := store.Inventory(ctx)
	if items[0].Available != 100 {
		t.Fatal(items)
	}
	pending, _ := store.Get(ctx, first.ID)
	if pending.Status != "pending" {
		t.Fatal(pending)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE orders DROP CONSTRAINT test_failure`); err != nil {
		t.Fatal(err)
	}
	if err := store.Process(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	order, err := store.Get(ctx, first.ID)
	if err != nil || order.Status != "reserved" {
		t.Fatalf("%v %v", order, err)
	}
	items, err = store.Inventory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if items[0].Available != 98 {
		t.Fatal(items)
	}

	// The consumer finished before the producer could record Kafka's acknowledgment.
	retryBatch, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(retryBatch) != 1 || retryBatch[0].Data.OrderID != first.ID || retryBatch[0].EventID != batch[0].EventID {
		t.Fatalf("expected the original event for order %s, got %v", first.ID, retryBatch)
	}
	if err := store.Process(ctx, retryBatch[0]); err != nil {
		t.Fatal(err)
	}
	items, err = store.Inventory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if items[0].Available != 98 {
		t.Fatalf("stock after replay = %d, want 98", items[0].Available)
	}
	if err := store.MarkBulkPublished(ctx, []string{first.ID}); err != nil {
		t.Fatal(err)
	}
	remaining, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected no unpublished orders after acknowledgment, got %v", remaining)
	}

	second, err := store.Create(ctx, "keyboard", 200)
	if err != nil {
		t.Fatal(err)
	}
	batch, err = store.Unpublished(ctx)
	if err != nil || len(batch) != 1 {
		t.Fatalf("%v %v", batch, err)
	}
	if err := store.Process(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	rejected, err := store.Get(ctx, second.ID)
	if err != nil || rejected.Status != "rejected" || rejected.Reason != "insufficient_stock" {
		t.Fatalf("%v %v", rejected, err)
	}
	// Once rejected, replay must not turn an order into a reservation after restock.
	if _, err := pool.Exec(ctx, `UPDATE inventory SET available=500 WHERE product_id='keyboard'`); err != nil {
		t.Fatal(err)
	}
	if err := store.Process(ctx, batch[0]); err != nil {
		t.Fatal(err)
	}
	items, _ = store.Inventory(ctx)
	if items[0].Available != 500 {
		t.Fatal(items)
	}
	rejected, _ = store.Get(ctx, second.ID)
	if rejected.Status != "rejected" {
		t.Fatal(rejected)
	}

	// Both orders have decisions, but only the first publication was acknowledged.
	counts, err := store.queries.OrderCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Pending != 0 || counts.Reserved != 1 || counts.Rejected != 1 || counts.Unpublished != 1 {
		t.Fatalf("unexpected order metrics: %+v", counts)
	}
	if _, err := store.queries.ConsumerLockWaits(ctx); err != nil {
		t.Fatal(err)
	}
}

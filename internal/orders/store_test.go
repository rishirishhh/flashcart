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
	for i := 0; i < 2; i++ {
		if err := store.Process(ctx, batch[0]); err != nil {
			t.Fatal(err)
		}
	}
	order, err := store.Get(ctx, first.ID)
	if err != nil || order.Status != "reserved" {
		t.Fatalf("%v %v", order, err)
	}
	items, _ = store.Inventory(ctx)
	if items[0].Available != 98 {
		t.Fatal(items)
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
}

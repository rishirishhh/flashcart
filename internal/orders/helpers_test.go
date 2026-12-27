package orders

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"flashcart/db"
	"flashcart/internal/events"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func setupTestStore(t *testing.T) (context.Context, *Store, *pgxpool.Pool) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run database integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "orders_test_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := db.Setup(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return ctx, NewStore(pool), pool
}

// Build from the saved order so callers control event order independently of the publication backlog.
func createTestOrder(t *testing.T, ctx context.Context, store *Store, quantity int) (Order, events.OrderPlaced) {
	t.Helper()
	order, err := store.Create(ctx, "keyboard", quantity)
	if err != nil {
		t.Fatal(err)
	}
	return order, events.OrderPlaced{
		EventID: order.EventID, EventType: "order.placed", SchemaVersion: 1,
		OccurredAt: order.CreatedAt,
		Data:       events.OrderData{OrderID: order.ID, ProductID: order.ProductID, Quantity: order.Quantity},
	}
}

func assertInventory(t *testing.T, ctx context.Context, store *Store, want int) {
	t.Helper()
	items, err := store.Inventory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if item.ProductID == "keyboard" {
			if item.Available != want {
				t.Fatalf("keyboard stock = %d, want %d", item.Available, want)
			}
			return
		}
	}
	t.Fatal("keyboard missing from inventory")
}

func assertOrderStatus(t *testing.T, ctx context.Context, store *Store, id, want string) Order {
	t.Helper()
	order, err := store.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if order.Status != want {
		t.Fatalf("order %s status = %q, want %q", id, order.Status, want)
	}
	return order
}

func assertReservationCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("reservation count = %d, want %d", got, want)
	}
}

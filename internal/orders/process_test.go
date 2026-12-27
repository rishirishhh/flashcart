package orders

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestProcessReservesInventory(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 2)

	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}

	assertOrderStatus(t, ctx, store, order.ID, "reserved")
	assertInventory(t, ctx, store, 98)
	assertReservationCount(t, ctx, pool, 1)
}

func TestProcessRollsBackOnFailure(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 2)
	// Fail the final status update after the reservation savepoint has been released.
	if _, err := pool.Exec(ctx, `ALTER TABLE orders ADD CONSTRAINT test_failure CHECK(status <> 'reserved')`); err != nil {
		t.Fatal(err)
	}

	err := store.Process(ctx, event)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "test_failure" {
		t.Fatalf("expected test_failure constraint violation, got %v", err)
	}
	assertInventory(t, ctx, store, 100)
	assertReservationCount(t, ctx, pool, 0)
	assertOrderStatus(t, ctx, store, order.ID, "pending")

	if _, err := pool.Exec(ctx, "ALTER TABLE orders DROP CONSTRAINT test_failure"); err != nil {
		t.Fatal(err)
	}
	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}
	assertOrderStatus(t, ctx, store, order.ID, "reserved")
	assertInventory(t, ctx, store, 98)
	assertReservationCount(t, ctx, pool, 1)
}

func TestProcessDuplicateEvent(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 2)
	for attempt := 1; attempt <= 2; attempt++ {
		if err := store.Process(ctx, event); err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
		assertOrderStatus(t, ctx, store, order.ID, "reserved")
		assertInventory(t, ctx, store, 98)
		assertReservationCount(t, ctx, pool, 1)
	}
}

func TestProcessInsufficientStock(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 200)
	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}

	rejected := assertOrderStatus(t, ctx, store, order.ID, "rejected")
	if rejected.Reason != "insufficient_stock" {
		t.Fatalf("unexpected rejection reason %q", rejected.Reason)
	}
	assertInventory(t, ctx, store, 100)
	assertReservationCount(t, ctx, pool, 0)
}

func TestProcessRejectedOrderAfterRestock(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 200)
	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}
	assertOrderStatus(t, ctx, store, order.ID, "rejected")
	if _, err := pool.Exec(ctx, `UPDATE inventory SET available=500 WHERE product_id='keyboard'`); err != nil {
		t.Fatal(err)
	}

	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}
	assertOrderStatus(t, ctx, store, order.ID, "rejected")
	assertInventory(t, ctx, store, 500)
	assertReservationCount(t, ctx, pool, 0)
}

func TestProcessBeforePublicationAcknowledgment(t *testing.T) {
	ctx, store, pool := setupTestStore(t)
	order, event := createTestOrder(t, ctx, store, 2)
	if err := store.Process(ctx, event); err != nil {
		t.Fatal(err)
	}
	assertOrderStatus(t, ctx, store, order.ID, "reserved")

	// The producer still needs to publish the original event after a lost acknowledgment.
	retry, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(retry) != 1 || retry[0] != event {
		t.Fatalf("expected original event %+v, got %+v", event, retry)
	}
	if err := store.Process(ctx, retry[0]); err != nil {
		t.Fatal(err)
	}
	assertInventory(t, ctx, store, 98)
	assertReservationCount(t, ctx, pool, 1)

	if err := store.MarkBulkPublished(ctx, []string{order.ID}); err != nil {
		t.Fatal(err)
	}
	remaining, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("unexpected unpublished orders after acknowledgment: %+v", remaining)
	}
}

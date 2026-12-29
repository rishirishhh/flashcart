package orders

import (
	"errors"
	"flashcart/internal/events"
	"testing"
)

func TestGetOrderNotFound(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	if _, err := store.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get returned %v, want ErrNotFound", err)
	}
}

func TestCreateOrderInvalidQuantity(t *testing.T) {
	store := NewStore(nil) // Validation must happen before accessing the database.
	if _, err := store.Create(t.Context(), "keyboard", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Create returned %v, want ErrInvalid", err)
	}
}

func TestCreateOrderUnknownProduct(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	if _, err := store.Create(ctx, "unknown", 1); !errors.Is(err, ErrProductNotFound) {
		t.Fatalf("Create returned %v, want ErrProductNotFound", err)
	}
}

func TestCreateOrderPending(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	order, _ := createTestOrder(t, ctx, store, 2)
	if order.Status != "pending" {
		t.Fatalf("created status = %q, want pending", order.Status)
	}
	assertOrderStatus(t, ctx, store, order.ID, "pending")
}

func TestUnpublishedOrders(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	_, want := createTestOrder(t, ctx, store, 2)
	batch, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch) != 1 || batch[0] != want {
		t.Fatalf("unpublished = %+v, want only %+v", batch, want)
	}
}

func TestMarkBulkPublished(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	first, _ := createTestOrder(t, ctx, store, 2)
	second, _ := createTestOrder(t, ctx, store, 3)
	_, pending := createTestOrder(t, ctx, store, 4)

	if err := store.MarkBulkPublished(ctx, []string{first.ID, second.ID}); err != nil {
		t.Fatal(err)
	}
	remaining, err := store.Unpublished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining[0] != pending {
		t.Fatalf("remaining = %+v, want only %+v", remaining, pending)
	}
}

func TestProcessBatchEmpty(t *testing.T) {
	tests := []struct {
		name    string
		batch   []events.OrderPlaced
		wantErr error
	}{
		{"nil batch", nil, nil},
		{"empty batch", []events.OrderPlaced{}, nil},
	}

	store := NewStore(nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := store.ProcessBatch(t.Context(), tt.batch)
			if errors.Is(err, tt.wantErr) == false {
				t.Fatalf("test failed = %q , expected = %q", tt.name, tt.wantErr)
			}
		})
	}
}

func TestProcessBatchSuccess(t *testing.T) {
	orders := []struct {
		name     string
		quantity int
	}{
		{"order A", 10},
		{"order B", 20},
		{"order C", 30},
	}
	ctx, store, pool := setupTestStore(t)

	batch := make([]events.OrderPlaced, 0, len(orders))
	createdOrders := make([]Order, 0, len(orders))

	for _, order := range orders {
		created, event := createTestOrder(t, ctx, store, order.quantity)

		batch = append(batch, event)
		createdOrders = append(createdOrders, created)
	}

	err := store.ProcessBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}

	for i, order := range createdOrders {
		t.Run(orders[i].name, func(t *testing.T) {
			assertOrderStatus(t, ctx, store, order.ID, "reserved")
		})
	}
	assertInventory(t, ctx, store, 40)
	assertReservationCount(t, ctx, pool, 3)
}

// func TestProcessBatchMixedOutcomes(t *testing.T) {
// 	order := []struct {
// 		name     string
// 		quantity int
// 	}{
// 		{"order A", 40},
// 		{"order B", 80},
// 		{"order C", 30},
// 	}

// 	ctx, store, pool := setupTestStore(t)

// }

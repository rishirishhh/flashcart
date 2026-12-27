package orders

import "testing"

func TestOrderCounts(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	first, available := createTestOrder(t, ctx, store, 2)
	_, oversized := createTestOrder(t, ctx, store, 200)
	if err := store.Process(ctx, available); err != nil {
		t.Fatal(err)
	}
	if err := store.Process(ctx, oversized); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkPublished(ctx, first.ID); err != nil {
		t.Fatal(err)
	}

	counts, err := store.queries.OrderCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Pending != 0 || counts.Reserved != 1 || counts.Rejected != 1 || counts.Unpublished != 1 {
		t.Fatalf("unexpected order metrics: %+v", counts)
	}
}

func TestConsumerLockWaits(t *testing.T) {
	ctx, store, _ := setupTestStore(t)
	if _, err := store.queries.ConsumerLockWaits(ctx); err != nil {
		t.Fatal(err)
	}
}

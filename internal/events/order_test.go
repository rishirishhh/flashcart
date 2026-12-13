package events

import (
	"testing"
	"time"
)

func TestOrderPlacedValidate(t *testing.T) {
	tests := []struct {
		name   string
		change func(*OrderPlaced)
		want   string
	}{
		{"valid", func(*OrderPlaced) {}, ""},
		{"missing event ID", func(e *OrderPlaced) { e.EventID = "" }, "event_id is required"},
		{"blank event ID", func(e *OrderPlaced) { e.EventID = " \t" }, "event_id is required"},
		{"wrong type", func(e *OrderPlaced) { e.EventType = "order.cancelled" }, "event_type must be order.placed"},
		{"missing type", func(e *OrderPlaced) { e.EventType = "" }, "event_type must be order.placed"},
		{"unsupported schema", func(e *OrderPlaced) { e.SchemaVersion = 2 }, "schema_version must be 1"},
		{"missing time", func(e *OrderPlaced) { e.OccurredAt = time.Time{} }, "occurred_at is required"},
		{"missing order ID", func(e *OrderPlaced) { e.Data.OrderID = "" }, "order_id is required"},
		{"blank order ID", func(e *OrderPlaced) { e.Data.OrderID = " " }, "order_id is required"},
		{"missing product ID", func(e *OrderPlaced) { e.Data.ProductID = "" }, "product_id is required"},
		{"blank product ID", func(e *OrderPlaced) { e.Data.ProductID = "\n" }, "product_id is required"},
		{"zero quantity", func(e *OrderPlaced) { e.Data.Quantity = 0 }, "quantity must be at least 1"},
		{"negative quantity", func(e *OrderPlaced) { e.Data.Quantity = -1 }, "quantity must be at least 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := OrderPlaced{
				EventID: "evt_001", EventType: "order.placed", SchemaVersion: 1,
				OccurredAt: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC),
				Data:       OrderData{OrderID: "order_001", ProductID: "keyboard", Quantity: 1},
			}
			tt.change(&event)
			err := event.Validate()
			if tt.want == "" {
				if err != nil {
					t.Fatalf("valid event rejected: %v", err)
				}
			} else if err == nil || err.Error() != tt.want {
				t.Fatalf("Validate() = %v, want %q", err, tt.want)
			}
		})
	}
}

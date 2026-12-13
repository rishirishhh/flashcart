package events

import (
	"errors"
	"strings"
	"time"
)

// OrderPlaced records an accepted purchase request, not a stock reservation.
type OrderPlaced struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	SchemaVersion int       `json:"schema_version"`
	OccurredAt    time.Time `json:"occurred_at"`
	Data          OrderData `json:"data"`
}

// OrderData describes a single-product order for the first milestone.
type OrderData struct {
	OrderID   string `json:"order_id"`
	ProductID string `json:"product_id"`
	Quantity  int    `json:"quantity"`
}

// Validate checks whether this event can be processed by inventory.
func (e OrderPlaced) Validate() error {
	if strings.TrimSpace(e.EventID) == "" {
		return errors.New("event_id is required")
	}
	if e.EventType != "order.placed" {
		return errors.New("event_type must be order.placed")
	}
	if e.SchemaVersion != 1 {
		return errors.New("schema_version must be 1")
	}
	if e.OccurredAt.IsZero() {
		return errors.New("occurred_at is required")
	}
	if strings.TrimSpace(e.Data.OrderID) == "" {
		return errors.New("order_id is required")
	}
	if strings.TrimSpace(e.Data.ProductID) == "" {
		return errors.New("product_id is required")
	}
	if e.Data.Quantity < 1 {
		return errors.New("quantity must be at least 1")
	}
	return nil
}

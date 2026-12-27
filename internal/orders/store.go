package orders

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"flashcart/internal/dbsql"
	"flashcart/internal/events"
	"flashcart/internal/inventory"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalid         = errors.New("product_id must be nonblank and quantity must be between 1 and 2147483647")
	ErrNotFound        = errors.New("order not found")
	ErrProductNotFound = errors.New("product not found")
)

type Order struct {
	ID        string    `json:"id"`
	EventID   string    `json:"-"`
	ProductID string    `json:"product_id"`
	Quantity  int       `json:"quantity"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Item struct {
	ProductID string `json:"product_id"`
	Available int    `json:"available"`
}

type Store struct {
	pool    *pgxpool.Pool
	queries *dbsql.Queries
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, queries: dbsql.New(pool)}
}

func toOrder(row dbsql.Order, err error) (Order, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, err
	}
	return Order{
		ID: row.OrderID, EventID: row.EventID, ProductID: row.ProductID,
		Quantity: int(row.Quantity), Status: row.Status, Reason: row.Reason,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}, nil
}

func (s *Store) Create(ctx context.Context, product string, quantity int) (Order, error) {
	if strings.TrimSpace(product) == "" || quantity < 1 || int64(quantity) > 2147483647 {
		return Order{}, ErrInvalid
	}
	// The pending row is also the durable publication backlog. A Kafka outage
	// cannot strand an accepted order in memory: the publisher retries this row.
	o, err := toOrder(s.queries.CreateOrder(ctx, dbsql.CreateOrderParams{
		OrderID: "order_" + rand.Text(), EventID: "evt_" + rand.Text(),
		ProductID: product, Quantity: int32(quantity),
	}))
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" && pgErr.ConstraintName == "orders_product_id_fkey" {
		return Order{}, ErrProductNotFound
	}
	return o, err
}

func (s *Store) Get(ctx context.Context, id string) (Order, error) {
	return toOrder(s.queries.GetOrder(ctx, id))
}

func (s *Store) Inventory(ctx context.Context) ([]Item, error) {
	rows, err := s.queries.ListInventory(ctx)
	if err != nil {
		return nil, err
	}
	items := make([]Item, len(rows))
	for i, row := range rows {
		items[i] = Item{ProductID: row.ProductID, Available: int(row.Available)}
	}
	return items, nil
}

func (s *Store) Unpublished(ctx context.Context) ([]events.OrderPlaced, error) {
	rows, err := s.queries.ListUnpublished(ctx)
	if err != nil {
		return nil, err
	}
	batch := make([]events.OrderPlaced, len(rows))
	for i, row := range rows {
		batch[i] = events.OrderPlaced{
			EventID: row.EventID, EventType: "order.placed", SchemaVersion: 1,
			OccurredAt: row.CreatedAt,
			Data: events.OrderData{
				OrderID: row.OrderID, ProductID: row.ProductID, Quantity: int(row.Quantity),
			},
		}
	}
	return batch, nil
}

func (s *Store) MarkPublished(ctx context.Context, id string) error {
	return s.MarkBulkPublished(ctx, []string{id})
}

func (s *Store) MarkBulkPublished(ctx context.Context, orderIDs []string) error {
	if len(orderIDs) == 0 {
		return nil
	}
	return s.queries.MarkPublished(ctx, orderIDs)
}

func (s *Store) Process(ctx context.Context, e events.OrderPlaced) error {
	return s.ProcessBatch(ctx, []events.OrderPlaced{e})
}

func (s *Store) ProcessBatch(ctx context.Context, batch []events.OrderPlaced) error {
	if len(batch) == 0 {
		return nil
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()

	for i, event := range batch {
		if err := s.processInTx(ctx, tx, event); err != nil {
			return fmt.Errorf("process order %s at batch index %d: %w", event.Data.OrderID, i, err)
		}
	}

	// Reservation, stock deduction, and final API status become durable together.
	return tx.Commit(ctx)
}

func (s *Store) processInTx(
	ctx context.Context, tx pgx.Tx, e events.OrderPlaced,
) error {
	q := s.queries.WithTx(tx)
	order, err := toOrder(q.LockOrder(ctx, e.Data.OrderID))
	if err != nil {
		return err
	}

	if order.EventID != e.EventID || order.ProductID != e.Data.ProductID || order.Quantity != e.Data.Quantity {
		return fmt.Errorf("event does not match stored order %s", order.ID)
	}

	if order.Status != "pending" {
		return nil
	}

	result, err := inventory.ReserveInTx(ctx, tx, order.ID, order.ProductID, order.Quantity)
	if err != nil {
		return err
	}

	status, reason := "reserved", ""
	switch result {
	case inventory.Reserved, inventory.AlreadyReserved:
	case inventory.OutOfStock:
		status, reason = "rejected", "insufficient_stock"
	default:
		return fmt.Errorf("unexpected reservation result %q", result)
	}
	if err := q.SetOrderDecision(ctx, dbsql.SetOrderDecisionParams{
		OrderID: order.ID, Status: status, Reason: reason,
	}); err != nil {
		return err
	}

	return nil
}

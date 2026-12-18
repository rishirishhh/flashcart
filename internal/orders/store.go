package orders

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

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

type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const columns = `order_id,event_id,product_id,quantity,status,reason,created_at,updated_at`

func readOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.EventID, &o.ProductID, &o.Quantity, &o.Status, &o.Reason, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrNotFound
	}
	return o, err
}

func (s *Store) Create(ctx context.Context, product string, quantity int) (Order, error) {
	if strings.TrimSpace(product) == "" || quantity < 1 || int64(quantity) > 2147483647 {
		return Order{}, ErrInvalid
	}
	// The pending row is also the durable publication backlog. A Kafka outage
	// cannot strand an accepted order in memory: the publisher retries this row.
	o, err := readOrder(s.pool.QueryRow(ctx, `INSERT INTO orders(order_id,event_id,product_id,quantity)
 VALUES($1,$2,$3,$4) RETURNING `+columns, "order_"+rand.Text(), "evt_"+rand.Text(), product, quantity))
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" && pgErr.ConstraintName == "orders_product_id_fkey" {
		return Order{}, ErrProductNotFound
	}
	return o, err
}

func (s *Store) Get(ctx context.Context, id string) (Order, error) {
	return readOrder(s.pool.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE order_id=$1`, id))
}

func (s *Store) Inventory(ctx context.Context) ([]Item, error) {
	rows, err := s.pool.Query(ctx, `SELECT product_id,available FROM inventory ORDER BY product_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []Item{}
	for rows.Next() {
		var item Item
		if err := rows.Scan(&item.ProductID, &item.Available); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *Store) Unpublished(ctx context.Context) ([]events.OrderPlaced, error) {
	rows, err := s.pool.Query(ctx, `SELECT event_id,order_id,product_id,quantity,created_at
 FROM orders WHERE published_at IS NULL ORDER BY created_at LIMIT 100`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	batch := []events.OrderPlaced{}
	for rows.Next() {
		e := events.OrderPlaced{EventType: "order.placed", SchemaVersion: 1}
		if err := rows.Scan(&e.EventID, &e.Data.OrderID, &e.Data.ProductID, &e.Data.Quantity, &e.OccurredAt); err != nil {
			return nil, err
		}
		batch = append(batch, e)
	}
	return batch, rows.Err()
}

func (s *Store) MarkPublished(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE orders SET published_at=now() WHERE order_id=$1 AND published_at IS NULL`, id)
	return err
}

func (s *Store) MarkBulkPublished(ctx context.Context, orderIds []string) error {
	if len(orderIds) == 0 {
		return nil
	}

	_, err := s.pool.Exec(ctx, `UPDATE orders SET published_at = NOW() WHERE order_id = ANY($1::text[]) AND published_at IS NULL`, orderIds)
	return err
}

func (s *Store) Process(ctx context.Context, e events.OrderPlaced) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	// Lock the order so concurrent delivery cannot change a completed decision.
	order, err := readOrder(tx.QueryRow(ctx, `SELECT `+columns+` FROM orders WHERE order_id=$1 FOR UPDATE`, e.Data.OrderID))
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
	if _, err := tx.Exec(ctx, `UPDATE orders SET status=$2,reason=$3,updated_at=now() WHERE order_id=$1`, order.ID, status, reason); err != nil {
		return err
	}
	// Reservation, stock deduction, and final API status become durable together.
	return tx.Commit(ctx)
}

package inventory

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Result string

const (
	Reserved        Result = "reserved"
	AlreadyReserved Result = "already_reserved"
	OutOfStock      Result = "out_of_stock"
)

var (
	ErrInvalidInput   = errors.New("invalid reservation input")
	ErrOrderConflict  = errors.New("order already reserved with different details")
	ErrUnknownProduct = errors.New("unknown product")
)

// Store uses a connection pool so separate requests can reserve concurrently.
// The caller owns the pool and closes it when the application stops.
type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Reserve atomically records one reservation per order and decreases stock.
// OutOfStock is not persisted: a later retry may succeed after replenishment.
// A commit error can have an unknown outcome; retry using the same order ID.
func (s *Store) Reserve(ctx context.Context, orderID, productID string, quantity int) (result Result, err error) {
	return reserve(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	}, orderID, productID, quantity)
}

// ReserveInTx uses a savepoint so the caller can atomically save order status
// with the reservation. Reserved becomes durable only when the caller commits.
func ReserveInTx(ctx context.Context, tx pgx.Tx, orderID, productID string, quantity int) (Result, error) {
	return reserve(ctx, tx.Begin, orderID, productID, quantity)
}

func reserve(ctx context.Context, begin func(context.Context) (pgx.Tx, error), orderID, productID string, quantity int) (result Result, err error) {
	if strings.TrimSpace(orderID) == "" || strings.TrimSpace(productID) == "" || quantity < 1 || int64(quantity) > 2147483647 {
		return "", fmt.Errorf("%w: IDs must be nonblank and quantity must fit a positive PostgreSQL INTEGER", ErrInvalidInput)
	}

	// 1. Read Committed lets a duplicate insert wait for its competitor, then
	// read the reservation that the competitor committed.
	tx, err := begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin reservation: %w", err)
	}
	defer func() {
		// Cleanup must work even if the request context was cancelled.
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if rollbackErr := tx.Rollback(cleanupCtx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			result = ""
			err = errors.Join(err, fmt.Errorf("rollback reservation: %w", rollbackErr))
		}
	}()

	// 2. The primary key arbitrates concurrent attempts for the same order.
	inserted, err := tx.Exec(ctx, `INSERT INTO reservations (order_id, product_id, quantity)
 VALUES ($1, $2, $3) ON CONFLICT (order_id) DO NOTHING`, orderID, productID, quantity)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" && pgErr.ConstraintName == "reservations_product_id_fkey" {
			return "", fmt.Errorf("%w: %s", ErrUnknownProduct, productID)
		}
		return "", fmt.Errorf("insert reservation: %w", err)
	}
	if inserted.RowsAffected() == 0 {
		var existingProduct string
		var existingQuantity int
		if err := tx.QueryRow(ctx, `SELECT product_id, quantity FROM reservations WHERE order_id = $1`, orderID).Scan(&existingProduct, &existingQuantity); err != nil {
			return "", fmt.Errorf("read existing reservation: %w", err)
		}
		if existingProduct != productID || existingQuantity != quantity {
			return "", fmt.Errorf("%w: %s", ErrOrderConflict, orderID)
		}
		return AlreadyReserved, nil // No writes; deferred rollback ends the transaction.
	}

	// 3. Check and subtract in one statement, not a read followed by a write.
	updated, err := tx.Exec(ctx, `UPDATE inventory SET available = available - $1
 WHERE product_id = $2 AND available >= $1`, quantity, productID)
	if err != nil {
		return "", fmt.Errorf("decrease inventory: %w", err)
	}
	if updated.RowsAffected() == 0 {
		return OutOfStock, nil // Deferred rollback removes the tentative reservation.
	}

	// 4. Only a successful commit reports Reserved.
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit reservation: %w", err)
	}
	return Reserved, nil
}

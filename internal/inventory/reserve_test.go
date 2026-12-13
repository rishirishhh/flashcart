package inventory

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestReserveInvalidInput(t *testing.T) {
	store := NewStore(nil) // Invalid requests must not touch the database.
	for _, input := range []struct {
		order, product string
		quantity       int
	}{
		{"", "keyboard", 1}, {" \t", "keyboard", 1}, {"a", "", 1},
		{"a", "keyboard", 0}, {"a", "keyboard", -1},
	} {
		result, err := store.Reserve(context.Background(), input.order, input.product, input.quantity)
		if result != "" || !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("got %q, %v", result, err)
		}
	}
}

func TestReservePostgres(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := "inventory_test_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.MaxConns = 12
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	sql, err := os.ReadFile("../../db/init/001_inventory.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	store := NewStore(pool)
	assertState := func(product string, stock, reservations int) {
		t.Helper()
		var gotStock, gotReservations int
		if err := pool.QueryRow(ctx, `SELECT available FROM inventory WHERE product_id=$1`, product).Scan(&gotStock); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM reservations WHERE product_id=$1`, product).Scan(&gotReservations); err != nil {
			t.Fatal(err)
		}
		if gotStock != stock || gotReservations != reservations {
			t.Fatalf("%s: stock=%d reservations=%d; want %d/%d", product, gotStock, gotReservations, stock, reservations)
		}
	}
	for _, tc := range []struct {
		name, order, product string
		quantity             int
		want                 Result
		wantErr              error
	}{
		{"reserve", "A", "keyboard", 2, Reserved, nil},
		{"duplicate", "A", "keyboard", 2, AlreadyReserved, nil},
		{"conflicting quantity", "A", "keyboard", 3, "", ErrOrderConflict},
		{"insufficient stock", "B", "keyboard", 200, OutOfStock, nil},
		{"unknown product", "C", "missing", 1, "", ErrUnknownProduct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := store.Reserve(ctx, tc.order, tc.product, tc.quantity)
			if got != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %q/%v; want %q/%v", got, err, tc.want, tc.wantErr)
			}
			assertState("keyboard", 98, 1)
		})
	}
	t.Run("conflicting product", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `INSERT INTO inventory VALUES ('mouse', 10)`); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Reserve(ctx, "A", "mouse", 2); !errors.Is(err, ErrOrderConflict) {
			t.Fatal(err)
		}
		assertState("mouse", 10, 0)
	})
	t.Run("cancelled request", func(t *testing.T) {
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if got, err := store.Reserve(cancelled, "cancelled", "keyboard", 1); err == nil || got != "" {
			t.Fatalf("%q %v", got, err)
		}
		assertState("keyboard", 98, 1)
	})
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprintf("concurrent_duplicate=%t", duplicate), func(t *testing.T) {
			product := fmt.Sprintf("concurrent_%t", duplicate)
			if _, err := pool.Exec(ctx, `INSERT INTO inventory VALUES ($1, 20)`, product); err != nil {
				t.Fatal(err)
			}
			type outcome struct {
				result Result
				err    error
			}
			outcomes := make(chan outcome, 100)
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					order := fmt.Sprintf("%s_%d", product, i)
					if duplicate {
						order = "same_order"
					}
					result, err := store.Reserve(ctx, order, product, 1)
					outcomes <- outcome{result, err}
				}(i)
			}
			close(start)
			wg.Wait()
			close(outcomes)
			counts := map[Result]int{}
			for o := range outcomes {
				if o.err != nil {
					t.Fatal(o.err)
				}
				counts[o.result]++
			}
			if duplicate {
				if counts[Reserved] != 1 || counts[AlreadyReserved] != 99 {
					t.Fatal(counts)
				}
				assertState(product, 19, 1)
			} else {
				if counts[Reserved] != 20 || counts[OutOfStock] != 80 {
					t.Fatal(counts)
				}
				assertState(product, 0, 20)
			}
		})
	}
}

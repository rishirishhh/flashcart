package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"flashcart/internal/orders"
)

type fakeStore struct {
	err   error
	calls int
}

func (s *fakeStore) Create(_ context.Context, product string, quantity int) (orders.Order, error) {
	s.calls++
	return orders.Order{ID: "order_test", ProductID: product, Quantity: quantity, Status: "pending"}, s.err
}
func (s *fakeStore) Get(_ context.Context, id string) (orders.Order, error) {
	return orders.Order{ID: id, Status: "reserved"}, s.err
}
func (s *fakeStore) Inventory(context.Context) ([]orders.Item, error) {
	return []orders.Item{{ProductID: "keyboard", Available: 98}}, s.err
}

func TestAPI(t *testing.T) {
	for _, tt := range []struct {
		name, method, path, body string
		err                      error
		status, calls            int
	}{
		{"create", "POST", "/orders", `{"product_id":"keyboard","quantity":2}`, nil, 202, 1},
		{"malformed", "POST", "/orders", `{`, nil, 400, 0},
		{"unknown field", "POST", "/orders", `{"quantity":2,"price":5}`, nil, 400, 0},
		{"extra JSON", "POST", "/orders", `{} {}`, nil, 400, 0},
		{"invalid order", "POST", "/orders", `{"quantity":0}`, orders.ErrInvalid, 400, 1},
		{"missing product", "POST", "/orders", `{"product_id":"x","quantity":1}`, orders.ErrProductNotFound, 404, 1},
		{"DB unavailable", "POST", "/orders", `{"product_id":"keyboard","quantity":1}`, errors.New("offline"), 503, 1},
		{"get order", "GET", "/orders/order_test", "", nil, 200, 0},
		{"missing order", "GET", "/orders/missing", "", orders.ErrNotFound, 404, 0},
		{"inventory", "GET", "/inventory", "", nil, 200, 0},
		{"missing route", "GET", "/missing", "", nil, 404, 0},
		{"wrong method", "DELETE", "/orders/order_test", "", nil, 405, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := &fakeStore{err: tt.err}
			response := httptest.NewRecorder()
			NewHandler(store).ServeHTTP(response, httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body)))
			if response.Code != tt.status || store.calls != tt.calls {
				t.Fatalf("status=%d calls=%d body=%s", response.Code, store.calls, response.Body.String())
			}
			if response.Header().Get("Content-Type") != "application/json" {
				t.Fatal("response is not JSON")
			}
			var body map[string]any
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if tt.status >= 400 && body["error"] == nil {
				t.Fatal("missing error envelope")
			}
			if tt.status == 202 && (body["status"] != "pending" || response.Header().Get("Location") != "/orders/order_test") {
				t.Fatal(body)
			}
		})
	}
}

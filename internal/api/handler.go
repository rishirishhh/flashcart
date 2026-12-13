package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"flashcart/internal/orders"
)

type Store interface {
	Create(context.Context, string, int) (orders.Order, error)
	Get(context.Context, string) (orders.Order, error)
	Inventory(context.Context) ([]orders.Item, error)
}

func NewHandler(store Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			ProductID string `json:"product_id"`
			Quantity  int    `json:"quantity"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			failure(w, 400, "invalid_json", "Send a JSON object with product_id and quantity.")
			return
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			failure(w, 400, "invalid_json", "Send exactly one JSON object.")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		order, err := store.Create(ctx, input.ProductID, input.Quantity)
		if errors.Is(err, orders.ErrInvalid) {
			failure(w, 400, "invalid_order", err.Error())
			return
		}
		if errors.Is(err, orders.ErrProductNotFound) {
			failure(w, 404, "product_not_found", err.Error())
			return
		}
		if err != nil {
			log.Printf("create order: %v", err)
			failure(w, 503, "unavailable", "Could not save the order.")
			return
		}
		w.Header().Set("Location", "/orders/"+order.ID)
		writeJSON(w, http.StatusAccepted, order)
	})
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		order, err := store.Get(ctx, r.PathValue("id"))
		if errors.Is(err, orders.ErrNotFound) {
			failure(w, 404, "order_not_found", err.Error())
			return
		}
		if err != nil {
			log.Printf("get order: %v", err)
			failure(w, 503, "unavailable", "Could not load the order.")
			return
		}
		writeJSON(w, 200, order)
	})
	mux.HandleFunc("GET /inventory", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		items, err := store.Inventory(ctx)
		if err != nil {
			log.Printf("get inventory: %v", err)
			failure(w, 503, "unavailable", "Could not load inventory.")
			return
		}
		writeJSON(w, 200, map[string]any{"items": items})
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	// Normalize unmatched routes and unsupported methods into the same JSON format.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, pattern := mux.Handler(r)
		if pattern == "" {
			probe := r.Clone(r.Context())
			probe.Method = "GET"
			_, get := mux.Handler(probe)
			probe.Method = "POST"
			_, post := mux.Handler(probe)
			if get != "" || post != "" {
				allow := "GET, HEAD"
				if post != "" {
					allow = "POST"
				}
				w.Header().Set("Allow", allow)
				failure(w, 405, "method_not_allowed", "Method not allowed.")
				return
			}
			failure(w, 404, "not_found", "Endpoint not found.")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func failure(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

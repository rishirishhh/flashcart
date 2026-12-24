package telemetry

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"flashcart/internal/dbsql"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Handler keeps monitoring separate from the order business logic.
func Handler(next http.Handler, pool *pgxpool.Pool) http.Handler {
	registry := prometheus.NewRegistry()
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "flashcart_http_requests_total", Help: "Completed API requests, excluding monitoring and health."}, []string{"method", "route", "status"})
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "flashcart_http_request_duration_seconds", Help: "API request latency, excluding asynchronous order processing.", Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}}, []string{"method", "route"})
	registry.MustRegister(requests, latency, newDatabaseCollector(pool), collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	// Start key series at zero so the first traffic burst is visible to Prometheus.
	for _, status := range []string{"202", "400", "404", "503"} {
		requests.WithLabelValues("POST", "/orders", status)
	}
	latency.WithLabelValues("POST", "/orders")
	metrics := promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			metrics.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		route := "other"
		switch {
		case r.URL.Path == "/orders":
			route = "/orders"
		case strings.HasPrefix(r.URL.Path, "/orders/"):
			route = "/orders/{id}"
		case r.URL.Path == "/inventory":
			route = "/inventory"
		}
		method := r.Method
		switch method {
		case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
		default:
			method = "OTHER"
		}
		response := &statusWriter{ResponseWriter: w, status: 200}
		start := time.Now()
		next.ServeHTTP(response, r)
		requests.WithLabelValues(method, route, strconv.Itoa(response.status)).Inc()
		latency.WithLabelValues(method, route).Observe(time.Since(start).Seconds())
	})
}

type statusWriter struct {
	http.ResponseWriter
	status  int
	written bool
}

func (w *statusWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if w.written {
		return
	}
	w.status = code
	w.written = true
	w.ResponseWriter.WriteHeader(code)
}
func (w *statusWriter) Write(body []byte) (int, error) {
	if !w.written {
		w.WriteHeader(200)
	}
	return w.ResponseWriter.Write(body)
}
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type databaseCollector struct {
	queries                        *dbsql.Queries
	orders, unpublished, stock, up *prometheus.Desc
	lockWaiters, oldestLockWait    *prometheus.Desc
}

func newDatabaseCollector(pool *pgxpool.Pool) *databaseCollector {
	return &databaseCollector{queries: dbsql.New(pool),
		orders:         prometheus.NewDesc("flashcart_orders", "Persisted orders by current status.", []string{"status"}, nil),
		unpublished:    prometheus.NewDesc("flashcart_unpublished_orders", "Orders without a recorded Kafka publication acknowledgment.", nil, nil),
		stock:          prometheus.NewDesc("flashcart_inventory_available", "Units available per product.", []string{"product_id"}, nil),
		up:             prometheus.NewDesc("flashcart_database_metrics_up", "Whether the database metrics snapshot succeeded.", nil, nil),
		lockWaiters:    prometheus.NewDesc("flashcart_postgres_consumer_lock_waiters", "Consumer sessions currently waiting for a PostgreSQL lock.", nil, nil),
		oldestLockWait: prometheus.NewDesc("flashcart_postgres_consumer_oldest_lock_wait_seconds", "Age of the oldest current PostgreSQL lock wait among consumer sessions.", nil, nil),
	}
}
func (c *databaseCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.orders
	ch <- c.unpublished
	ch <- c.stock
	ch <- c.up
	ch <- c.lockWaiters
	ch <- c.oldestLockWait
}
func (c *databaseCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	counts, err := c.queries.OrderCounts(ctx)
	if err != nil {
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	// Sample all replicas once here. A wait can be on a transaction ID, even for a row update.
	locks, err := c.queries.ConsumerLockWaits(ctx)
	if err != nil {
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	items, err := c.queries.ListInventory(ctx)
	if err != nil {
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(c.orders, prometheus.GaugeValue, float64(counts.Pending), "pending")
	ch <- prometheus.MustNewConstMetric(c.orders, prometheus.GaugeValue, float64(counts.Reserved), "reserved")
	ch <- prometheus.MustNewConstMetric(c.orders, prometheus.GaugeValue, float64(counts.Rejected), "rejected")
	ch <- prometheus.MustNewConstMetric(c.unpublished, prometheus.GaugeValue, float64(counts.Unpublished))
	ch <- prometheus.MustNewConstMetric(c.lockWaiters, prometheus.GaugeValue, float64(locks.Waiters))
	ch <- prometheus.MustNewConstMetric(c.oldestLockWait, prometheus.GaugeValue, locks.OldestWait)
	for _, item := range items {
		ch <- prometheus.MustNewConstMetric(c.stock, prometheus.GaugeValue, float64(item.Available), item.ProductID)
	}
}

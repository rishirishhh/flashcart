-- name: CreateOrder :one
INSERT INTO orders (order_id, event_id, product_id, quantity)
VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: GetOrder :one
SELECT * FROM orders WHERE order_id = $1;

-- name: LockOrder :one
SELECT * FROM orders WHERE order_id = $1 FOR UPDATE;

-- name: SetOrderDecision :exec
UPDATE orders SET status = $2, reason = $3, updated_at = now()
WHERE order_id = $1;

-- name: ListUnpublished :many
SELECT event_id, order_id, product_id, quantity, created_at
FROM orders
WHERE published_at IS NULL
ORDER BY created_at
LIMIT 100;

-- name: MarkPublished :exec
UPDATE orders SET published_at = now()
WHERE order_id = ANY(sqlc.arg(order_ids)::text[]) AND published_at IS NULL;

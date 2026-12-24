-- name: ListInventory :many
SELECT product_id, available FROM inventory ORDER BY product_id;

-- name: InsertReservation :execrows
INSERT INTO reservations (order_id, product_id, quantity)
VALUES ($1, $2, $3)
ON CONFLICT (order_id) DO NOTHING;

-- name: GetReservation :one
SELECT product_id, quantity FROM reservations WHERE order_id = $1;

-- name: DecreaseInventory :execrows
UPDATE inventory SET available = available - sqlc.arg(quantity)::integer
WHERE product_id = sqlc.arg(product_id) AND available >= sqlc.arg(quantity)::integer;

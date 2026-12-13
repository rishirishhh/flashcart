BEGIN;

-- One row per product: how many units are still available to reserve?
CREATE TABLE IF NOT EXISTS inventory (
    product_id TEXT PRIMARY KEY,
    available INTEGER NOT NULL CHECK (available >= 0)
);

-- One reservation per order. This will prevent duplicate stock deductions
-- when we implement the reservation transaction in the next lesson.
CREATE TABLE IF NOT EXISTS reservations (
    order_id TEXT PRIMARY KEY,
    product_id TEXT NOT NULL REFERENCES inventory(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0)
);

-- Re-running this seed must never refill stock that has already been used.
INSERT INTO inventory (product_id, available)
VALUES ('keyboard', 100)
ON CONFLICT (product_id) DO NOTHING;

COMMIT;

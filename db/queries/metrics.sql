-- name: OrderCounts :one
SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
       count(*) FILTER (WHERE status = 'reserved') AS reserved,
       count(*) FILTER (WHERE status = 'rejected') AS rejected,
       count(*) FILTER (WHERE published_at IS NULL) AS unpublished
FROM orders;

-- name: ConsumerLockWaits :one
SELECT count(DISTINCT l.pid) AS waiters,
       coalesce(extract(epoch FROM clock_timestamp() - min(l.waitstart)), 0)::float8 AS oldest_wait
FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid
WHERE NOT l.granted AND a.datname = current_database()
  AND a.application_name = 'flashcart-consumer';

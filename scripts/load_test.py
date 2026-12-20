"""Local closed-loop load test with round-robin orders and live Grafana metrics.
Every run clears all Flashcart orders, reservations and inventory, including manual data.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import math
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]


def percentile(values, fraction):
    values = sorted(values)
    return round(values[max(0, math.ceil(len(values) * fraction) - 1)], 2) if values else None


def distribute(total, products):
    # Round-robin requests give the first few products one extra order.
    share, extra = divmod(total, len(products))
    return {product: share + (i < extra) for i, product in enumerate(products)}


def check_product(outcome, stock, orders):
    reserved = min(stock, orders)
    return (outcome['persisted'] == orders and outcome['pending'] == 0
            and outcome['reserved'] == outcome['reservation_rows'] == outcome['reserved_units'] == reserved
            and outcome['rejected'] == orders - reserved
            and outcome['available'] == stock - reserved)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--orders', type=int, default=1000)
    parser.add_argument('--users', type=int, default=50, help='maximum concurrent clients, each making one request at a time')
    parser.add_argument('--stock', type=int, default=100, help='total units shared across all products')
    parser.add_argument('--products', type=int, default=1, help='number of products to distribute orders across (default: 1)')
    parser.add_argument('--timeout', type=int, default=180, help='seconds to wait for final order decisions')
    args = parser.parse_args()
    if min(args.orders, args.users, args.stock, args.products, args.timeout) < 1 or args.stock > 2147483647:
        parser.error('counts/timeouts must be positive and stock must fit a PostgreSQL INTEGER')
    products = ['loadtest_' + uuid.uuid4().hex[:12] for _ in range(args.products)]
    stock = distribute(args.stock, products)
    demand = distribute(args.orders, products)
    seed_values = ','.join(f"('{product}',{units})" for product, units in stock.items())
    product_ids = ','.join(f"'{product}'" for product in products)

    def sql(query):
        return subprocess.run(['docker', 'compose', 'exec', '-T', 'postgres', 'psql', '-U', 'flashcart', '-d', 'flashcart',
                               '-v', 'ON_ERROR_STOP=1', '-qAt'], cwd=ROOT, input=query, text=True,
                              capture_output=True, check=True, timeout=15).stdout.strip()

    with urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=5) as response:
        assert response.status == 200
    print('Resetting all Flashcart orders, reservations and inventory before seeding this run.', flush=True)
    # Reset and seed atomically so a failed insert rolls back the reset too.
    sql(f"""BEGIN;
        TRUNCATE TABLE reservations, orders, inventory RESTART IDENTITY;
        INSERT INTO inventory(product_id,available) VALUES {seed_values};
        COMMIT;""")
    label = f'Product: {products[0]}' if args.products == 1 else f'Products: {args.products}'
    print(f'{label}; {args.stock} total units; {args.orders} orders; up to {args.users} concurrent clients.', flush=True)
    print('Watch http://localhost:3000/d/flashcart while this runs.', flush=True)
    bodies = [json.dumps({'product_id': product, 'quantity': 1}).encode() for product in products]

    def submit(i):
        body = bodies[i % len(bodies)]
        start = time.perf_counter()
        request = urllib.request.Request('http://127.0.0.1:8080/orders', data=body,
                                         headers={'Content-Type': 'application/json'}, method='POST')
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                payload = json.load(response)
                return response.status, (time.perf_counter()-start)*1000, payload.get('id')
        except urllib.error.HTTPError as error:
            error.close()
            return error.code, (time.perf_counter()-start)*1000, None
        except (urllib.error.URLError, TimeoutError, OSError):
            return 'network_error', (time.perf_counter()-start)*1000, None

    started = time.perf_counter()
    responses = []
    with ThreadPoolExecutor(max_workers=args.users) as executor:
        for future in as_completed([executor.submit(submit, i) for i in range(args.orders)]):
            responses.append(future.result())
    submission_seconds = time.perf_counter()-started
    statuses = Counter(str(status) for status, _, _ in responses)
    print(f'HTTP submission finished in {submission_seconds:.2f}s: {dict(statuses)}', flush=True)

    def snapshot():
        # Aggregate separately so joining orders and reservations cannot multiply counts.
        query = f"""WITH inventory_run AS (
            SELECT product_id, available FROM inventory WHERE product_id IN ({product_ids})
        ), decisions AS (
            SELECT product_id, count(*) AS persisted,
                   count(*) FILTER (WHERE status='pending') AS pending,
                   count(*) FILTER (WHERE status='reserved') AS reserved,
                   count(*) FILTER (WHERE status='rejected') AS rejected
            FROM orders JOIN inventory_run USING (product_id) GROUP BY product_id
        ), allocations AS (
            SELECT product_id, count(*) AS reservation_rows, sum(quantity) AS reserved_units
            FROM reservations JOIN inventory_run USING (product_id) GROUP BY product_id
        )
        SELECT json_object_agg(product_id, json_build_object(
            'persisted', coalesce(persisted, 0), 'pending', coalesce(pending, 0),
            'reserved', coalesce(reserved, 0), 'rejected', coalesce(rejected, 0),
            'available', available, 'reservation_rows', coalesce(reservation_rows, 0),
            'reserved_units', coalesce(reserved_units, 0)
        )) FROM inventory_run
        LEFT JOIN decisions USING (product_id) LEFT JOIN allocations USING (product_id);"""
        outcomes = json.loads(sql(query))
        if not outcomes or outcomes.keys() != stock.keys():
            raise RuntimeError('Test inventory changed during the run. Run one load test at a time.')
        return outcomes

    deadline = time.perf_counter()+args.timeout
    last = None
    while True:
        by_product = snapshot()
        state = {key: sum(row[key] for row in by_product.values()) for key in by_product[products[0]]}
        if state != last:
            print(f"Processing: pending={state['pending']} reserved={state['reserved']} rejected={state['rejected']} stock={state['available']}", flush=True)
            last = state
        if state['pending'] == 0 or time.perf_counter() >= deadline:
            break
        time.sleep(1)
    total_seconds = time.perf_counter()-started
    latency = [elapsed for status, elapsed, _ in responses if status == 202]
    failed_products = [p for p in products if not check_product(by_product[p], stock[p], demand[p])]
    passed = statuses.get('202', 0) == args.orders and not failed_products
    decisions = state['reserved'] + state['rejected']
    report = {'products': args.products, 'initial_stock': args.stock,
              'requested_orders': args.orders, 'concurrent_clients': args.users,
              'http_statuses': dict(statuses), 'submission_seconds': round(submission_seconds, 2),
              'accepted_requests_per_second': round(statuses.get('202', 0)/submission_seconds, 2),
              'decisions_per_second': round(decisions/total_seconds, 2),
              'successful_post_latency_ms': {'p50': percentile(latency, .5), 'p95': percentile(latency, .95), 'p99': percentile(latency, .99)},
              'all_decisions_observed_after_seconds': round(total_seconds, 2) if state['pending'] == 0 else None,
              'post_submission_drain_seconds': round(total_seconds-submission_seconds, 2),
              'outcomes': state, 'failed_products': failed_products, 'passed': passed,
              'notes': 'Local Python closed-loop clients on the same host; not unique logged-in users or a production capacity estimate. Completion is polled every second.'}
    if args.products == 1:
        report['product_id'] = products[0]
    results = ROOT/'load-results'
    results.mkdir(exist_ok=True)
    suffix = f'_{args.products}products' if args.products > 1 else ''
    path = results / f'{products[0]}{suffix}.json'
    print(json.dumps(report, indent=2), flush=True)
    report['per_product'] = {
        p: {'initial_stock': stock[p], 'requested_orders': demand[p], **by_product[p]} for p in products
    }
    path.write_text(json.dumps(report, indent=2)+'\n')
    print(f'Report: {path}\nThe next run will clear all Flashcart data in PostgreSQL.', flush=True)
    if not passed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()

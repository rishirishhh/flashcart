"""Local closed-loop load test: distinct product, real API, live Grafana metrics.
No new Python packages are required. Test orders remain available in the dashboard.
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--orders', type=int, default=1000)
    parser.add_argument('--users', type=int, default=50, help='maximum concurrent clients, each making one request at a time')
    parser.add_argument('--stock', type=int, default=100)
    parser.add_argument('--timeout', type=int, default=180, help='seconds to wait for final order decisions')
    args = parser.parse_args()
    if min(args.orders, args.users, args.stock, args.timeout) < 1 or args.stock > 2147483647:
        parser.error('counts/timeouts must be positive and stock must fit a PostgreSQL INTEGER')
    product = 'loadtest_' + uuid.uuid4().hex[:12]

    def sql(query):
        return subprocess.run(['docker', 'compose', 'exec', '-T', 'postgres', 'psql', '-U', 'flashcart', '-d', 'flashcart',
                               '-v', 'ON_ERROR_STOP=1', '-At', '-c', query], cwd=ROOT, text=True,
                              capture_output=True, check=True, timeout=15).stdout.strip()

    with urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=5) as response:
        assert response.status == 200
    sql(f"""BEGIN;
        CREATE TEMP TABLE completed_load_products ON COMMIT DROP AS
        SELECT product_id FROM inventory AS i
        WHERE i.product_id ~ '^loadtest_[0-9a-f]{{12}}$'
          AND NOT EXISTS (
              SELECT 1 FROM orders AS o
              WHERE o.product_id = i.product_id
                AND (o.status = 'pending' OR o.published_at IS NULL)
          );
        DELETE FROM reservations WHERE product_id IN (SELECT product_id FROM completed_load_products);
        DELETE FROM orders WHERE product_id IN (SELECT product_id FROM completed_load_products);
        DELETE FROM inventory WHERE product_id IN (SELECT product_id FROM completed_load_products);
        INSERT INTO inventory(product_id,available) VALUES ('{product}',{args.stock});
        COMMIT;""")
    print(f'Product: {product}; {args.stock} units; {args.orders} orders; up to {args.users} concurrent clients.', flush=True)
    print('Watch http://localhost:3000/d/flashcart while this runs.', flush=True)
    body = json.dumps({'product_id': product, 'quantity': 1}).encode()

    def submit(_):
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
        # All values come from the dedicated product, including requests whose HTTP response was lost.
        query = f"""SELECT json_build_object(
          'persisted',count(*),'pending',count(*) FILTER(WHERE status='pending'),
          'reserved',count(*) FILTER(WHERE status='reserved'),'rejected',count(*) FILTER(WHERE status='rejected'),
          'available',(SELECT available FROM inventory WHERE product_id='{product}'),
          'reservation_rows',(SELECT count(*) FROM reservations WHERE product_id='{product}'),
          'reserved_units',(SELECT coalesce(sum(quantity),0) FROM reservations WHERE product_id='{product}')
        ) FROM orders WHERE product_id='{product}'"""
        return json.loads(sql(query))

    deadline = time.perf_counter()+args.timeout
    last = None
    while True:
        state = snapshot()
        if state != last:
            print(f"Processing: pending={state['pending']} reserved={state['reserved']} rejected={state['rejected']} stock={state['available']}", flush=True)
            last = state
        if state['pending'] == 0 or time.perf_counter() >= deadline:
            break
        time.sleep(1)
    total_seconds = time.perf_counter()-started
    latency = [elapsed for status, elapsed, _ in responses if status == 202]
    passed = (statuses.get('202', 0) == args.orders and state['persisted'] == args.orders
              and state['pending'] == 0 and state['available'] >= 0
              and state['reserved'] == min(args.stock, args.orders)
              and state['reserved'] == state['reservation_rows'] == state['reserved_units']
              and state['available'] + state['reserved_units'] == args.stock
              and state['reserved'] + state['rejected'] == args.orders)
    report = {'product_id': product, 'requested_orders': args.orders, 'concurrent_clients': args.users,
              'http_statuses': dict(statuses), 'submission_seconds': round(submission_seconds, 2),
              'accepted_requests_per_second': round(statuses.get('202', 0)/submission_seconds, 2),
              'successful_post_latency_ms': {'p50': percentile(latency, .5), 'p95': percentile(latency, .95), 'p99': percentile(latency, .99)},
              'all_decisions_observed_after_seconds': round(total_seconds, 2) if state['pending'] == 0 else None,
              'post_submission_drain_seconds': round(total_seconds-submission_seconds, 2),
              'outcomes': state, 'passed': passed,
              'notes': 'Local Python closed-loop clients on the same host; not unique logged-in users or a production capacity estimate. Completion is polled every second.'}
    results = ROOT/'load-results'
    results.mkdir(exist_ok=True)
    path = results/(product+'.json')
    path.write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps(report, indent=2), flush=True)
    print(f'Report: {path}\nThis run remains visible in Grafana until cleanup on a later run.', flush=True)
    if not passed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()

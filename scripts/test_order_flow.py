"""Exercise the API, producer and consumer with isolated Kafka and PostgreSQL test data."""
import concurrent.futures
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]
NAME = 'api_test_' + uuid.uuid4().hex[:12]
DOCKER = ['docker', 'compose', 'exec', '-T']


def run(args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, text=True,
                          capture_output=True, timeout=90, **kwargs).stdout.strip()


def sql(statement):
    return run(DOCKER + ['postgres', 'psql', '-U', 'flashcart', '-d', 'flashcart',
                         '-v', 'ON_ERROR_STOP=1', '-At', '-c', statement])


def kafka(tool, *args, **kwargs):
    return run(DOCKER + ['kafka', '/opt/kafka/bin/' + tool,
                         '--bootstrap-server', 'localhost:9092', *args], **kwargs)


def wait_for_metric(base, name, minimum):
    for _ in range(60):
        with urllib.request.urlopen(base + '/metrics', timeout=5) as response:
            samples = response.read().decode().splitlines()
        for line in samples:
            if line.partition(' ')[0].partition('{')[0] == name and float(line.split()[1]) >= minimum:
                return
        time.sleep(.1)
    raise AssertionError(f'{name} did not reach {minimum}')


def main():
    before = sql('SELECT * FROM public.inventory ORDER BY product_id; SELECT * FROM public.reservations ORDER BY order_id;')
    processes, locker = [], None
    schema_created = False
    with tempfile.TemporaryDirectory(prefix='flashcart-api-') as directory:
        tmp = Path(directory)
        run(['go', 'build', '-o', str(tmp) + '/', './cmd/api', './cmd/producer', './cmd/consumer'])
        try:
            sql(f'CREATE SCHEMA {NAME}')
            schema_created = True
            with socket.socket() as sock, socket.socket() as metrics_sock:
                sock.bind(('127.0.0.1', 0))
                port = sock.getsockname()[1]
                metrics_sock.bind(('127.0.0.1', 0))
                consumer_addr = f'127.0.0.1:{metrics_sock.getsockname()[1]}'
            base = f'http://127.0.0.1:{port}'
            env = dict(os.environ, HTTP_ADDR=f'127.0.0.1:{port}', KAFKA_BROKER='localhost:9092', KAFKA_TOPIC=NAME,
                       KAFKA_GROUP=NAME,
                       DATABASE_URL=f'postgres://flashcart:flashcart_local@localhost:5432/flashcart?sslmode=disable&search_path={NAME}')

            def request(method, path, body=None, expected=200):
                data = None if body is None else json.dumps(body).encode()
                req = urllib.request.Request(base + path, data=data, method=method,
                                             headers={'Content-Type': 'application/json'})
                try:
                    response = urllib.request.urlopen(req, timeout=10)
                except urllib.error.HTTPError as error:
                    response = error
                with response:
                    result = json.load(response)
                    assert response.status == expected, (response.status, result)
                    return result

            def start(role, label):
                log_path = tmp / (label + '.log')
                with log_path.open('w') as log:
                    role_env = env
                    if role == 'consumer':
                        role_env = dict(env, CONSUMER_METRICS_ADDR=consumer_addr, PGAPPNAME='flashcart-consumer')
                    proc = subprocess.Popen([str(tmp / role)], cwd=ROOT, env=role_env, stdout=log, stderr=subprocess.STDOUT)
                processes.append(proc)
                for _ in range(300):
                    if proc.poll() is not None:
                        raise AssertionError(log_path.read_text())
                    if role != 'api':
                        return proc
                    try:
                        request('GET', '/health')
                        return proc
                    except (urllib.error.URLError, TimeoutError):
                        time.sleep(0.1)
                raise AssertionError(log_path.read_text())

            def post(quantity):
                result = request('POST', '/orders', {'product_id': 'keyboard', 'quantity': quantity}, 202)
                assert result['status'] == 'pending'
                return result['id']

            def final(order_id):
                for _ in range(500):
                    order = request('GET', '/orders/' + order_id)
                    if order['status'] != 'pending':
                        return order
                    time.sleep(0.1)
                raise AssertionError('Order did not finish: ' + order_id)

            def stock():
                return request('GET', '/inventory')['items'][0]['available']

            api = start('api', 'api')
            assert stock() == 100
            request('POST', '/orders', {'product_id': 'keyboard', 'quantity': 0}, 400)
            request('POST', '/orders', {'product_id': 'missing', 'quantity': 1}, 404)
            request('GET', '/orders/missing', expected=404)
            first = post(2)
            assert request('GET', '/orders/' + first)['status'] == 'pending'
            assert sql(f'SELECT count(*) FROM {NAME}.orders WHERE published_at IS NULL') == '1'
            producer = start('producer', 'producer')
            for _ in range(100):
                if sql(f'SELECT count(*) FROM {NAME}.orders WHERE published_at IS NOT NULL') == '1':
                    break
                time.sleep(.2)
            else:
                raise AssertionError((tmp / 'producer.log').read_text())
            assert request('GET', '/orders/' + first)['status'] == 'pending'
            assert stock() == 100
            print('PASS: API accepted work alone and producer published while consumer was offline.', flush=True)
            proc = start('consumer', 'consumer')
            assert final(first)['status'] == 'reserved'
            assert stock() == 98
            rejected = post(200)
            assert final(rejected)['reason'] == 'insufficient_stock'
            assert stock() == 98
            print('PASS: create/status/inventory endpoints, validation, reservation, and rejection.', flush=True)

            # Deliberately duplicate the exact accepted event on Kafka.
            event = json.loads(sql(f"SELECT json_build_object('event_id',event_id,'event_type','order.placed','schema_version',1,'occurred_at',created_at,'data',json_build_object('order_id',order_id,'product_id',product_id,'quantity',quantity)) FROM {NAME}.orders WHERE order_id='{first}'"))
            kafka('kafka-console-producer.sh', '--topic', NAME, '--property', 'parse.key=true', '--property', 'key.separator=:',
                  input=first + ':' + json.dumps(event) + '\n')
            # The replay must reach the consumer before we check for duplicate deductions.
            for metric in ('messages_total', 'processing_duration_seconds_count', 'commit_duration_seconds_count'):
                wait_for_metric('http://' + consumer_addr, 'flashcart_consumer_' + metric, 3)
            assert stock() == 98

            # Block only the temporary reservation table, accept an order, and kill only the consumer.
            lock_log = tmp / 'lock.log'
            with lock_log.open('w') as log:
                locker = subprocess.Popen(DOCKER + ['postgres', 'psql', '-U', 'flashcart', '-d', 'flashcart', '-v', 'ON_ERROR_STOP=1', '-At'],
                                          cwd=ROOT, stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, text=True)
            locker.stdin.write(f"BEGIN; LOCK TABLE {NAME}.reservations IN ACCESS EXCLUSIVE MODE; SELECT 'locked';\n")
            locker.stdin.flush()
            for _ in range(100):
                if 'locked' in lock_log.read_text():
                    break
                time.sleep(.1)
            else:
                raise AssertionError(lock_log.read_text())
            pending = post(1)
            assert request('GET', '/orders/' + pending)['status'] == 'pending'
            wait_for_metric(base, 'flashcart_postgres_consumer_lock_waiters', 1)
            wait_for_metric(base, 'flashcart_postgres_consumer_oldest_lock_wait_seconds', .01)
            print('PASS: consumer metrics recorded the replay and an active PostgreSQL lock wait.', flush=True)
            proc.kill()
            proc.wait(timeout=5)
            locker.stdin.write('ROLLBACK;\n\\q\n')
            locker.stdin.flush()
            locker.wait(timeout=15)
            locker = None
            assert api.poll() is None and producer.poll() is None
            proc = start('consumer', 'restarted')
            assert final(pending)['status'] == 'reserved'
            assert stock() == 97
            assert request('GET', '/orders/' + rejected)['status'] == 'rejected'
            print('PASS: duplicate delivery is safe; pending and final orders survive consumer restart.', flush=True)

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
                ids = list(executor.map(post, [4] * 30))
                outcomes = list(executor.map(final, ids))
            assert sum(o['status'] == 'reserved' for o in outcomes) == 24
            assert sum(o['status'] == 'rejected' for o in outcomes) == 6
            assert stock() == 1
            print('PASS: 30 concurrent orders competed for 97 units without overselling.', flush=True)
            for worker in (proc, producer, api):
                worker.terminate()
                worker.wait(timeout=30)
                assert worker.returncode == 0
        finally:
            if locker is not None and locker.poll() is None:
                locker.communicate('ROLLBACK;\n\\q\n', timeout=20)
            for proc in processes:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
            if schema_created:
                sql(f'DROP SCHEMA {NAME} CASCADE')
            # Wait for a killed member to leave if a test failed before clean shutdown.
            for _ in range(40):
                result = kafka('kafka-consumer-groups.sh', '--delete', '--group', NAME)
                if 'NON_EMPTY_GROUP' not in result:
                    break
                time.sleep(1)
            kafka('kafka-topics.sh', '--delete', '--if-exists', '--topic', NAME)
        after = sql('SELECT * FROM public.inventory ORDER BY product_id; SELECT * FROM public.reservations ORDER BY order_id;')
        assert before == after, 'Public inventory changed during test; check for other consumers.'
        print('PASS: test processes and resources cleaned up; existing stock preserved.', flush=True)


if __name__ == '__main__':
    main()

"""Exercise the long proxy over loopback, including the two observed loss modes."""
import select
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, IncompleteRead, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from native_ms148_reduce import check_upstream
from native_silo import Bucket, Proxy


class Listener(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 5

    def reply(self):
        self.rfile.read(int(self.headers.get('Content-Length', 0)))
        self.server.calls.append((self.client_address, self.command))
        path = self.path.split('/')[-1]
        if path == 'hold':
            self.server.pair.wait(timeout=3)
        if path == 'lost' or self.command == 'POST':
            self.close_connection = True
            return
        if path in ('partial', 'chunk'):
            header = 'Transfer-Encoding: chunked' if path == 'chunk' else 'Content-Length: 3'
            self.wfile.write(f'HTTP/1.1 200 OK\r\n{header}\r\n\r\n'.encode() + b'2')
            self.close_connection = True
            return
        code = int(path) if path.isdigit() else 200
        self.send_response_only(code)
        self.send_header('Content-Length', '0')
        if path == 'close':
            self.send_header('Connection', 'close')
        if path == 'eof':
            self.close_connection = True
        self.end_headers()

    do_HEAD = do_GET = do_POST = reply


class Transport(unittest.TestCase):
    def setUp(self):
        server = self.server = ThreadingHTTPServer(('127.0.0.1', 0), Listener)
        server.pair = threading.Barrier(2)
        server.calls = []
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        with patch.object(Bucket, 'control_request', return_value=(200,)):
            b = self.bucket = Bucket(server.server_port, profile='ms148')
        b.trace_mutations = True
        self.addCleanup(self.close_proxy)

    def close_proxy(self):
        b = self.bucket
        b.proxy.shutdown()
        b.thread.join()
        b.proxy.server_close()

    def send(self, path, method='GET'):
        b = self.bucket
        conn = HTTPConnection('127.0.0.1', b.port, timeout=5)
        try:
            body = b'<Delete><Object><Key>x</Key></Object></Delete>' if method == 'POST' else b''
            conn.request(method, f'/{b.name}/{path}', body)
            with conn.getresponse() as response:
                self.assertEqual(response.read(), b'')
                return response.status
        finally:
            conn.close()

    def test_exclusive_reuse_and_drain(self):
        b = self.bucket
        self.assertEqual(self.send('200', 'HEAD'), 200)
        self.assertEqual(self.send('304'), 304)
        self.assertEqual(self.send('412'), 412)
        self.assertEqual(len(set(a for a, _ in self.server.calls)), 1)
        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(list(pool.map(self.send, ['hold', 'hold'])), [200, 200])
        self.assertEqual(len(set(a for a, _ in self.server.calls[-2:])), 2)
        old = b.proxy
        with patch.object(b, 'inventory', side_effect=lambda **kw: self.assertEqual(old.idle, []) or {}):
            b.drain()
        stats = b.stats()
        prior = check_upstream(stats, {})
        self.assertEqual(prior, dict(fresh=2, reused=3))
        self.assertEqual(check_upstream(stats, prior), prior)
        with self.assertRaises(AssertionError):
            check_upstream(stats, dict(fresh=2, reused=1))
        self.assertEqual(self.send('close'), 200)
        self.assertEqual(self.send('200'), 200)
        self.assertEqual(b.upstream_sends, dict(fresh=4, reused=3))
        for group, key in (('operations', 'lost'), ('wire_operations', 'incomplete')):
            stats[group]['GET'][key] += 1
            with self.assertRaises(AssertionError):
                check_upstream(stats, {})
            stats[group]['GET'][key] -= 1
        for forged in (None, dict(fresh=2, reused=2), dict(fresh=1, reused=4)):
            if forged is None:
                stats.pop('upstream_sends')
            else:
                stats['upstream_sends'] = forged
            with self.assertRaises(AssertionError):
                check_upstream(stats, prior)

    def test_stale_connection_and_ambiguous_post(self):
        b = self.bucket
        self.send('200')
        _, conn = b.proxy.idle.pop()
        b.proxy.idle.append((time.monotonic() - 2, conn))
        self.send('200')
        self.assertIsNone(conn.sock)
        for _ in range(2):
            with self.assertRaises(RemoteDisconnected):
                self.send('?delete', 'POST')
        self.close_proxy()
        self.assertEqual(b.proxy.idle, [])
        self.assertEqual(b.upstream_sends, dict(fresh=2, reused=1))
        self.assertEqual([method for _, method in self.server.calls], ['GET', 'GET', 'POST'])
        self.assertEqual(b.request_budget.stats()['product'], 4)
        self.assertEqual([m['outcome'] for m in b.mutation_events], ['ambiguous', 'not_sent'])
        self.assertEqual(b.transport_failure_total, 1)
        self.assertEqual(b.operations['MULTI_DELETE']['lost'], 1)

    def test_lost_get(self):
        self.send('200')
        with self.assertRaises(RemoteDisconnected):
            self.send('lost')
        self.close_proxy()
        self.assertEqual(self.bucket.operations['GET']['lost'], 1)
        self.assertEqual(self.bucket.transport_failure_total, 1)
        self.assertEqual(len(self.server.calls), 2)

    def test_failed_bind_preserves_error(self):
        with patch.object(Proxy, 'server_bind', side_effect=OSError('unavailable')):
            with self.assertRaisesRegex(OSError, 'unavailable'):
                Proxy(self.bucket)

    def test_idle_eof_before_dispatch(self):
        self.send('eof')
        b = self.bucket
        _, conn = b.proxy.idle[-1]
        poll = select.poll()
        poll.register(conn.sock, select.POLLIN)
        self.assertTrue(poll.poll(2000))
        self.send('200')
        self.assertIsNone(conn.sock)
        self.assertEqual(b.upstream_sends, dict(fresh=2, reused=0))
        self.assertEqual(len(self.server.calls), 2)

    def test_incomplete_response_never_returns_to_listener(self):
        b = self.bucket
        for path in ['chunk', 'partial']:
            with self.assertRaises((AssertionError, IncompleteRead)):
                b.upstream_request('GET', '/' + path, {}, b'')
            self.assertEqual(b.proxy.idle, [])
        self.assertEqual(b.upstream_sends, dict(fresh=2, reused=0))

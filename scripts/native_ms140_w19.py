"""Bounded group-delivery application exercise; requires the supervised fixture."""
import json
import re
import subprocess
import sys
import tempfile
import time
from time import sleep
from collections import Counter
from pathlib import Path

from native_ms140_app import Client
from native_ms140_supervisor import Supervisor
from native_ms140_oracle import boundary

MEMBERS = ('orders', 'balances')


def bags(run, state):
    orders = [row['O'] for row in state['lineage']['images'] if 'O' in row]
    raw_orders = Counter(tuple(row) for row in orders)
    totals = {}
    for _, customer, amount in orders:
        totals[customer] = totals.get(customer, 0) + amount
    raw_balances = Counter({(customer, str(total)): 1 for customer, total in totals.items()})
    pg = json.loads(run.sql('''SELECT json_build_array(
        (SELECT coalesce(json_agg(json_build_array(order_id, customer_id, (amount*100)::bigint)), '[]'::json) FROM orders),
        (SELECT coalesce(json_agg(json_build_array(customer_id, total::text)), '[]'::json) FROM
            (SELECT customer_id, (sum(amount)*100)::bigint AS total FROM orders GROUP BY customer_id) b))'''))
    expected = (raw_orders, raw_balances)
    if len(pg) != 2 or tuple(Counter(map(tuple, rows)) for rows in pg) != expected:
        raise AssertionError('raw and PostgreSQL group bags differ')
    return tuple(dict(bag) for bag in expected)


def denied(value):
    if type(value) is not dict or set(value) != {'error'} or type(value['error']) is not str or not value['error']:
        raise AssertionError('expected explicit denial')


class Subscription:
    def __init__(self, slot, credential, directory, record):
        self.slot, self.credential, self.directory, self.record = slot, credential, directory, record
        self.generation = self.request = 0
        self.client = self.token = self.binding = None

    def call(self, ask, operation, token=None, mutation=False):
        request = self.request + 1 if mutation else 0
        command = f'app {self.slot} {self.credential} {self.generation} {request} {operation}'
        start = time.monotonic_ns()
        value = ask(command + (f' {token}' if token is not None else ''))
        status = value.get('status') if type(value) is dict else None
        confirmed = status in ('registered', 'acked', 'renewed', 'cancelled')
        self.record('ms140_app_control', slot=self.slot, operation=operation,
                    latency_ns=time.monotonic_ns() - start, pending=status == 'pending',
                    success=confirmed if mutation else type(value) is dict and 'error' not in value)
        if mutation and confirmed:
            self.request = request
        return value

    def register(self, ask, schema='v1.orders-balances.', members=MEMBERS):
        value = self.call(ask, 'register', mutation=True)
        if (type(value) is not dict or set(value) != {'status', 'generation', 'token', 'binding'}
                or value['status'] != 'registered' or type(value['generation']) is not int
                or value['generation'] != self.generation + 1
                or any(type(value[k]) is not str or not value[k] for k in ('token', 'binding'))
                or not re.fullmatch('h[0-9a-f]{64}', value['token'])
                or not value['binding'].startswith(schema)):
            raise AssertionError('registration failed')
        self.generation, self.token, self.binding = value['generation'], value['token'], value['binding']
        self.registered = time.monotonic()
        self.client = Client(self.directory, self.binding, members)

    def pull(self, ask, token):
        return self.call(ask, 'pull', token)

    def unit(self, ask, state, expected, snapshot=False, stop_after=None):
        token = self.token
        frames = []
        for index in range(68):
            value = self.pull(ask, token)
            if type(value) is not dict or 'error' in value:
                raise AssertionError('unexpected delivery refusal')
            if (value.get('sequence'), value.get('cut'), value.get('xid'), value.get('snapshot')) != (*boundary(state), snapshot):
                raise AssertionError('wrong group boundary')
            end = self.client.frame(value)
            self.record('ms140_client_frame', slot=self.slot, **{
                k: value[k] for k in ('kind', 'snapshot', 'sequence', 'cut', 'xid',
                                      'ordinal', 'member', 'last', 'rows')})
            frames.append(value)
            token = value['token']
            if index == stop_after:
                return frames
            if end is not None:
                if tuple(self.client.bag(member) for member in MEMBERS) != expected:
                    raise AssertionError('client group differs from independent bags')
                self.record('ms140_client_bags', slot=self.slot, boundary=boundary(state),
                            bags={m: [[*row, n] for row, n in sorted(self.client.bag(m).items())]
                                  for m in MEMBERS})
                self.token = end
                self.record('ms140_group_applied', slot=self.slot, boundary=boundary(state))
                return frames
        raise AssertionError('frame limit exceeded')

    def ack(self, ask):
        if self.call(ask, 'ack', self.token, mutation=True) != {'status': 'acked'}:
            raise AssertionError('acknowledgement failed')

    def close(self):
        if self.client:
            self.client.close()
            self.client = None


def stage_in_child(directory, binding, frames):
    # The child exits with a partially staged envelope, leaving only committed SQLite state.
    code = ("import json,sys; from native_ms140_app import Client; "
            "d,b,f=json.load(sys.stdin); c=Client(d,b,('orders','balances')); "
            "[c.frame(x) for x in f]; c.close()")
    result = subprocess.run([sys.executable, '-B', '-c', code], input=json.dumps([directory, binding, frames]),
                            text=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            timeout=10, cwd=str(Path(__file__).parent), check=False)
    if result.returncode:
        raise AssertionError('staged client process failed')


def exercise(run, base, proof):
    run.ms140_target = 'group'
    record = proof.record
    revisions = [0, 0, 0]
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix='ms140-app-') as directory:
        clients = [Subscription(i, run.ms140_credentials[i], str(Path(directory) / str(i)), record)
                   for i in range(3)]
        for client in clients:
            Path(client.directory).mkdir(mode=0o700)
        def grant(ask, slot, mask):
            revisions[slot] += 1
            result = ask(f'grant {slot} {revisions[slot]} {mask}')
            if result != {'status': 'granted', 'revision': revisions[slot]}:
                raise AssertionError('grant failed')
        def change(ask, prior, statement, keys, mapping=1):
            state = run.change(prior, statement, keys, mapping=mapping)
            run.observe(ask, state)
            return state, bags(run, state)
        try:
            with run.process('init', fault='manual', kill=True) as (ask, _):
                ready = ask()
                initial = run.snapshot()
                base.equal(ready, {'ready': initial['cut']})
                run.observe(ask, initial)
                initial_bags = bags(run, initial)
                grant(ask, 0, 1)
                denied(clients[0].call(ask, 'register', mutation=True))
                grant(ask, 0, 2)
                denied(clients[0].call(ask, 'register', mutation=True))
                mux = Supervisor(run.ms140_credentials)
                for slot, channel in enumerate(mux.channels):
                    grant(ask, slot, 3)
                    clients[slot].register(ask)
                    channel.submit(1, 0, 'pull', clients[slot].token)
                # Interrupt three snapshots at Begin. Retry each from its original handle.
                for slot, channel in enumerate(mux.channels):
                    base.equal(mux.turn(ask), slot)
                    begin = channel.receive()
                    base.equal(begin['kind'], 'begin')
                    frames = clients[slot].unit(ask, initial, initial_bags, snapshot=True)
                    base.equal(begin, frames[0])
                    clients[slot].ack(ask)
                record('ms140_snapshot_restarts', count=3, boundary=boundary(initial))
                first, first_bags = change(ask, initial,
                    'DELETE FROM orders WHERE order_id=101; INSERT INTO orders VALUES (111,1,10);',
                    [('O', 101), ('O', 111)])
                if first_bags[1] != initial_bags[1] or first_bags[0] == initial_bags[0]:
                    raise AssertionError('unchanged-member discriminator missing')
                denied(clients[1].pull(ask, clients[0].token))
                partial = clients[0].unit(ask, first, first_bags, stop_after=1)
                denied(clients[0].call(ask, 'ack', partial[-1]['token'], mutation=True))
                if partial[-1].get('member') != 'orders' or not partial[-1].get('last'):
                    raise AssertionError('disconnect did not follow orders')
                clients[0].close()
                stage_in_child(clients[0].directory, clients[0].binding, partial)
                clients[0].client = Client(clients[0].directory, clients[0].binding, MEMBERS)
                if clients[0].client.cursor != clients[0].token:
                    raise AssertionError('partial envelope advanced cursor')
                interrupted = {}
                for slot in (1, 2):
                    interrupted[slot] = clients[slot].unit(ask, first, first_bags, stop_after=1)
                    clients[slot].close()
            with run.process(fault='manual') as (ask, _):
                base.equal(ask(), {'ready': first['cut']})
                run.observe(ask, first)
                for slot in (1, 2):
                    client = clients[slot]
                    client.client = Client(client.directory, client.binding, MEMBERS)
                    token = client.token
                    if slot == 2:
                        replay = client.unit(ask, first, first_bags, stop_after=1)
                        base.equal(replay, interrupted[slot])
                        token = replay[-1]['token']
                    grant(ask, slot, 0)
                    denied(client.pull(ask, token))
                    base.equal(client.client.cursor, client.token)
                    record('ms140_group_replay_denied', slot=slot, frames_before_revocation=0 if slot == 1 else 2)
                previous_token = clients[0].token
                frames = clients[0].unit(ask, first, first_bags)
                balance_pages = [f for f in frames if f['kind'] == 'rows' and f['member'] == 'balances']
                if len(balance_pages) != 1 or balance_pages[0]['rows'] or not balance_pages[0]['last']:
                    raise AssertionError('unchanged member frame missing')
                clients[0].token = previous_token
                clients[0].unit(ask, first, first_bags)
                clients[0].ack(ask)
                # Revocation does not release the persisted registration throttle.
                remaining = max(c.registered for c in clients[1:]) + 5.01 - time.monotonic()
                if remaining > 0:
                    sleep(remaining)
                for slot in (1, 2):
                    grant(ask, slot, 3)
                    # A new generation owns a fresh local database and snapshot.
                    old_token = clients[slot].token
                    clients[slot].close()
                    Path(clients[slot].directory, 'application.sqlite3').unlink()
                    clients[slot].register(ask)
                    denied(clients[slot].pull(ask, old_token))
                    clients[slot].unit(ask, first, first_bags, snapshot=True)
                    clients[slot].ack(ask)
                second, second_bags = change(ask, first,
                    'ALTER TABLE orders ADD COLUMN note text COLLATE "C";'
                    'UPDATE orders SET amount=11 WHERE order_id=111;', [('O', 111)], mapping=2)
                base.equal(second['lineage']['mapping'], 2)
                record('ms140_group_additive', boundary=boundary(second), mapping=2)
                for client in clients:
                    client.unit(ask, second, second_bags)
                    client.ack(ask)
                last = second
                for amount in (12, 13, 14, 15):
                    last, expected = change(ask, last,
                        f'UPDATE orders SET amount={amount} WHERE order_id=111;', [('O', 111)], mapping=2)
                    for client in clients[1:]:
                        client.unit(ask, last, expected)
                        client.ack(ask)
                if time.monotonic() - started >= 60:
                    raise AssertionError('age expiry could mask lag refusal')
                expired = clients[0].pull(ask, clients[0].token)
                if expired != {'error': 'RS_CURSOR_EXPIRED', 'sqlstate': '55000',
                               'last': second['sequence'], 'earliest': last['sequence'], 'resnapshot': True}:
                    raise AssertionError('lagging group cursor did not expire')
                record('ms140_group_expiry', **expired)
        finally:
            for client in clients:
                client.close()

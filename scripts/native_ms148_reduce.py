"""Replay one pinned, complete MS-148 live trace without loading the campaign into memory."""
import argparse
import hashlib
import json
import math
import re
from collections import Counter, deque
from pathlib import Path
from types import SimpleNamespace

from native_lifecycle_fixture import PG_SETTINGS, base, replacement as proof
from native_ms130_oracle import SQL, raw_bag, verify_view
from native_ms140_costs import active_metadata, confirmed
from native_ms140_oracle import boundary, sales
from native_ms148_controls import CASES, registration

equal, require = base.equal, proof.require


def unique(items):
    result = dict(items)
    require(len(result) == len(items), 'duplicate trace field')
    return result


def records(path, expected, *, interrupt=False, long=False):
    require(re.fullmatch('[a-f0-9]{64}', expected), 'raw digest required')
    require(not (interrupt and long), 'invalid interruption profile')
    line_limit = (320 if long else 96) << 20
    byte_limit = (2 if long else 1) << 30
    digest = hashlib.sha256()
    previous = total = 0
    complete = False
    with path.open('rb') as stream:
        while line := stream.readline(line_limit):
            total += len(line)
            require(not complete and line.endswith(b'\n') and total <= byte_limit, 'trace framing')
            if not line.startswith(b'{'):
                require(line.startswith((b'scenario ms148\n', b'scenario ms140\n', b'exit ',
                                         b'inventory ms148 ', b'inventory ms140 ',
                                         b'scenario ms148-extended\n', b'inventory ms148-extended ')),
                        'unexpected trace output')
                digest.update(line)
                continue
            row = json.loads(line, object_pairs_hook=unique)
            require(type(row['ns']) is int and previous <= row['ns'], 'trace time reversal')
            previous = row['ns']
            name = row['event']
            if name == 'ms148_complete':
                complete = True
                equal(row['prior_digest'], digest.hexdigest())
            digest.update(line)
            require(name not in ('failure', 'reconciliation_required', 'key_custody')
                    and (interrupt or name != 'ms140_exit'),
                    'unresolved failure')
            if (interrupt or name.startswith('ms148_') or name in (
                    'fixture_start', 'fixture_pin', 'oracle', 'feedback', 'dropped', 'cleanup_verified',
                    'ms140_fault_applied', 'ms140_fault_control', 'ms140_store_close', 'drain_result', 'drain_inventory',
                    'ms140_client_bags', 'slot_initial', 'start', 'ms140_store_open',
                    'ms140_clock', 'ms140_commit_clock', 'child_high_water', 'silo_teardown',
                    'silo_stop', 'silo_network_teardown')):
                yield row
    require(complete and digest.hexdigest() == expected, 'incomplete trace or digest mismatch')


def distribution(samples):
    ordered = sorted(samples)
    return dict(n=len(ordered), p50=ordered[math.ceil(len(ordered) * 0.50) - 1],
                p95=ordered[math.ceil(len(ordered) * 0.95) - 1], maximum=ordered[-1]) if ordered else None


def raw_results(state):
    images = state['lineage']['images']
    customers = [row['C'] for row in images if 'C' in row]
    orders = [row['O'] for row in images if 'O' in row]
    rows = sorted(sales(state))
    counts = [[region, n] for region, n, _ in rows]
    amounts = [[region, cents] for region, _, cents in rows]
    equal(state['orders']['rows'], [[key, n, n] for key, _, n in orders])
    for key, result in zip(('r2', 'r3', 'r4', 'r5'), (counts, amounts, counts, amounts)):
        equal(state[key]['rows'], result)
    return raw_bag(4, customers, orders)


def results(state, value, q4, generation, size, *, bag=None):
    if bag is None:
        bag = raw_results(state)
    expected = {k: v for k, v in state.items() if k != 'lineage'}
    equal({key: value[key] for key in expected}, expected)
    equal(q4, [[list(r), w] for r, w in sorted(bag.items())])
    verify_view(value['view'], query=4, generation=generation, plan='indexed',
                cut=state['cut'], sequence=state['sequence'], bag=bag)
    require(value['queued'] == 0 and value['peak_queued'] <= 2
            and value['source_restart_lag'] <= 32 << 20, 'queue or lag')
    data = value['ledger']['data']
    equal(data['receipt'], state['lineage']['receipt'])
    equal(data['rows'], size)
    require(0 < data['bytes'] <= 65536, 'live source bound')
    return data


def check_clock(row):
    equal(row['uncertainty_ms'], 100)
    require(type(row['origin_ms']) is int and row['origin_ms'] > 0, 'invalid fixture clock origin')


def check_age(started_ns, prior_ns, row):
    # Registration, the age sample and the enclosing records use time.monotonic_ns().
    # Its origin can differ from the fixture's CLOCK_MONOTONIC on Darwin.
    age = row['age_ns']
    require(type(started_ns) is int and type(age) is int and age >= 0, 'invalid lease clock')
    sampled = started_ns + age
    require(prior_ns <= sampled <= row['ns'] and row['ns'] - sampled < 100_000_000
            and row['ns'] - started_ns < 60 * 10**9, 'expired or discontinuous client clock')


def check_registration(expected, fixture, pin, spec):
    # The expected pins must come from the registered invocation, never from the trace.
    equal([pin['source_revision'], pin['source_tree_sha256'], pin['binary_sha256'],
           fixture['daemon_id'], spec['daemon'], spec['size'], spec['arm'], spec['control'],
           spec['prefix'], spec['uninterrupted']],
          [expected.revision, expected.tree_sha256, expected.binary_sha256,
           expected.expected_daemon.split()[0], expected.expected_daemon, expected.size, expected.arm,
           expected.control, expected.prefix, expected.uninterrupted])
    require(re.fullmatch('[0-9a-f]{40}', expected.revision)
            and re.fullmatch('[0-9a-f]{64}', expected.tree_sha256)
            and re.fullmatch('[0-9a-f]{64}', expected.binary_sha256), 'invalid registration')
    silo = pin['silo']
    equal([fixture['image'], fixture['case'], fixture['count'], pin['case'],
           silo['fixture_id'], silo['image_reference'], silo['network_name'], silo['network_peers']],
          [proof.SILO_IMAGE, 'ms140', 5, 'ms140', fixture['fixture_id'], proof.SILO_IMAGE,
           fixture['network_name'], [silo['container_id']]])


def check_upstream(stats, previous):
    sends = stats.get('upstream_sends', {})
    require(set(sends) == {'fresh', 'reused'} and all(
        type(v) is int and v >= previous.get(k, 0) for k, v in sends.items())
        and (sends == previous or sends['fresh'] > previous.get('fresh', 0))
        and sum(sends.values()) == stats['requests'], 'upstream send count')
    ops, wire = stats['operations'], stats['wire_operations']
    require(stats['wire_handler_iterations'] == 0 and set(ops) == set(wire)
            and all(v['requests'] == v['success'] + v['failed'] == wire[k]['requests']
                    and v['lost'] == wire[k]['incomplete'] == 0 for k, v in ops.items()),
            'incomplete upstream exchange')
    return sends


class Replay:
    def __init__(self, events):
        self.events = iter(events)
        self.row = next(self.events)
        self.state = None
        self.generation = None
        self.services = self.request = self.client = self.epoch = self.total = 0
        self.operations = self.phase = self.debits = self.offers = self.price = 0
        self.window = 1
        self.l0, self.deleted = set(), set()
        self.mutations = Counter()
        self.versions = Counter()
        self.verified_rows = []
        self.publish, self.collection = [], []
        self.wal = deque()
        self.wal_id = self.wal_bytes = 0
        self.crossings, self.settled, self.pauses, self.times = [], [], [], []
        self.cold, self.continuation = [], []
        self.reason = self.schedule = None
        self.lateness = []
        self.workers = self.prefix_services = self.special_observations = 0
        self.startup = self.awaiting = None
        self.previous = {}
        self.upstream = None
        self.after = self.last_ns = 0
        self.registered_ns = None
        self.startup_compacted = self.last_compacted = []
        self.inventory, self.checkpoints = {}, deque()
        self.rss = self.cpu = self.downtime = self.last_mutation = self.last_started = 0
        self.prior_debt = set()
        self.window_compacted = set()
        self.stopped = None
        self.window_settlements, self.resources = [], []
        self.fixture = (0, 0)
        self.priced_collections = None

    def price_sample(self, product, size):
        require(type(product) is int and type(size) is int, "fixture counters")
        require(product >= self.fixture[0] and size >= self.fixture[1], 'fixture counter reset')
        self.fixture = (product, size)

    def at(self, name):
        return self.row is not None and self.row['event'] == name

    def take(self, name):
        require(self.at(name), f"expected {name}, saw {self.row['event'] if self.row else 'end'}")
        value = self.row
        self.last_ns = value['ns']
        if name in ('start', 'ms148_offer'):
            self.after = value['ns']
        self.row = next(self.events, None)
        if name.startswith('ms148_') and name not in ('ms148_start', 'ms148_complete'):
            equal([value['offers'], value['window'], value['debits'], value['services']],
                  [self.offers, self.window, self.debits, self.services])
        return value

    def oracle(self, order=None, regions=None):
        old = self.state
        state = self.take('oracle')['expected']
        self.state = state
        seq, cut, xid = boundary(state)
        equal(seq, self.offers + 1)
        equal([state['lineage'][k] for k in ('source', 'cut', 'sequence', 'floor')],
              [state['source'], cut, seq, cut])
        if old is None:
            images = [{'C': [1, 'North']}, {'C': [2, 'South']}]
            extra = 990 if self.special == 'orders' else self.n - 5
            images.extend({'C': [i, f'West-CH-Region-Unmatched-{i:07d}']}
                          for i in range(9, 9 + extra))
            images.extend([{'O': [101, 1, 200]}, {'O': [102, 1, 2000]}, {'O': [103, 2, 700]}])
            if self.special == 'orders':
                for i in range(29):
                    cid = 1 if i == 14 else 30 + (i if i < 14 else i - 15)
                    images.append({'O': [201 + i, cid, 100]})
            require(xid == 0 and cut > 0, 'invalid snapshot')
            changes = []
        else:
            equal(state['source'], old['source'])
            require(cut > old['cut'] and xid > 0, 'nonconsecutive source')
            images = list(old['lineage']['images'])
            kind = 'C' if regions else 'O'
            changes = []
            for new in regions or [order]:
                index = next(i for i, row in enumerate(images) if row.get(kind, [None])[0] == new[0])
                changes.append({'old': images[index], 'new': {kind: new}})
                images[index] = {kind: new}
        equal(state['lineage']['receipt'], [cut, xid, changes])
        require(state['lineage']['images'] == images, 'wrong source images')
        self.bag = raw_results(state)
        if old:
            delta = sales(old).keys() ^ sales(state).keys()
            keys = len(regions) if regions else 2
            rows = 2 * keys if regions else 3
            return 1 + keys + len({r[0] for r in delta}), 1 + rows + len(delta)

    def start(self, mode):
        start = self.take('start')
        self.workers += 1
        self.last_started = start['ns']
        manual = mode != 'drain' and self.special in ('manual', 'timeout', 'retirement')
        equal([start['worker'], start['mode'], start['fault']],
              [self.workers, mode, 'manual' if manual else None])
        require(self.workers <= self.max_workers, 'worker budget')

    def feedback(self):
        value = self.take('feedback')
        equal(value['slot'], 'wfslot')
        cut = self.state['cut']
        equal([value['active'], value['confirmed'], value['cut'], value['positions']],
              [True, cut, cut, [cut] * 3])
        require(0 <= value['lag'] <= 32 << 20, 'WAL lag')
        # A complete WAL response must precede even the feedback observation.
        self.wal.append((self.after, value['ns']))
        self.after = value['ns']

    def written(self, operation):
        prior = self.last_ns
        row = self.take('ms148_written')
        equal(row['operation'], operation)
        require(prior <= row['started_ns'] <= row['ns'], 'control interval')
        self.wal.append((row['started_ns'], row['ns']))

    def max_remaining(self):
        return 8192 - self.n - len(self.state['orders']['rows']) - len(self.state['sales']['rows']) - 2

    def resource_sample(self, value, kind):
        work, polls, budget = value['work'], value['polls'], value['ledger']['budget']
        opening = kind in ('init', 'resume')
        def counters(values):
            require(all(type(n) is int and 0 <= n < 1 << 64 for n in values), 'resource counters')

        equal(sorted(polls), ['due', 'grace', 'pending'])
        counters([*polls.values(), work['charged'], work['activation_charged'], work['last_sales']])
        if work['last_filtered'] is not None:
            counters([work['last_filtered']])
        ids = ('manifest', 'compactions', 'writer_epoch', 'compactor_epoch', 'sequence', 'wal', 'sorted_run')
        left, spend, floor = budget['remaining'], budget['spendable'], budget['successor']
        for domain in ids:
            counters([left[domain], spend[domain], floor[domain] if floor else 0])
            require(left[domain] >= spend[domain] + (floor[domain] if floor else 0),
                    'unfunded identifier grant')
        for field, length in (('dispatched', 2), ('confirmed', 2), ('work', 3), ('control', 3)):
            equal(len(budget[field]), length)
            counters(budget[field])
        posted, confirmed = budget['dispatched'], budget['confirmed']
        counters([budget['attempts'], budget['successor_puts'], budget['ready_tail']])
        require(budget['attempts'] >= posted[0] >= confirmed[0] >= len(self.wal)
                and posted[1] >= confirmed[1] > 0 and posted[0] >= budget['successor_puts'],
                'storage charges')
        if opening:
            limit = 4_000_000_000 if kind == 'init' else 1_789_226_154
            minimum = 8_000_000 if kind == 'init' else 339_269_010
            require(minimum <= work['activation_charged'] <= limit, 'activation budget')
            self.resources.append(dict(epoch=self.epoch, activation=work['activation_charged']))
        else:
            prior = self.resources[-1]
            equal(prior['activation'], work['activation_charged'])
            require(all(polls[k] >= prior['polls'][k] for k in polls)
                    and all(left[k] <= prior['budget']['remaining'][k] for k in ids)
                    and all(a >= b for k in ('confirmed', 'dispatched')
                            for a, b in zip(budget[k], prior['budget'][k]))
                    and budget['attempts'] >= prior['budget']['attempts'], 'resource reset')
        self.resources[-1].update(polls=polls, work=work, budget=budget,
                                  pending_denial=budget['pending_denial'])

    def observe(self, kind, debit=0):
        event = self.take('ms148_observed')
        equal(event['kind'], kind)
        value = event['value']
        data = results(self.state, value, event['q4'], self.generation, self.n, bag=self.bag)
        self.admission = value['data_admission']
        self.build_admission = value['build_admission']
        ledger = value['ledger']
        equal(ledger['budget']['terminal_wal'] is not None, kind == 'build')
        if kind in ('init', 'resume'):
            equal(ledger['epoch'], self.epoch + 1)
            self.epoch = ledger['epoch']
            self.startup = ledger['startup_remaining'], ledger['startup_manifest']
            self.startup_compacted = ledger['startup_compacted']
            selected = set(self.startup_compacted)
            equal(len(selected), len(self.startup_compacted))
            if kind == 'init':
                equal(self.startup, [8192, 0])
                equal(self.startup_compacted, [])
            else:
                available, manifest = self.startup
                last = self.verified_rows[-1]
                require(manifest >= last['manifest'] and available >= self.verified,
                        'lost capacity or older manifest on resume')
                equal(manifest, max(int(Path(k).stem) for k in self.inventory if '/manifest/' in k))
                require(selected <= {Path(k).stem for k in self.inventory if '/compacted/' in k},
                        'missing selected SST at startup')
                if manifest == last['manifest']:
                    equal(sorted(selected), sorted(self.last_compacted))
                if not selected.difference(self.last_compacted):
                    equal(available, self.verified)
                self.remaining = available
        if self.startup is not None:
            equal([ledger['startup_remaining'], ledger['startup_manifest']], self.startup)
        if self.workers:
            equal(ledger['startup_compacted'], self.startup_compacted)
            self.resource_sample(value, kind)
        equal(ledger['epoch'], self.epoch)
        self.versions[kind] += 8192 - self.remaining if kind == 'init' else debit
        self.remaining -= debit
        require(0 <= self.remaining <= self.max_remaining(), 'ledger bounds')
        equal(ledger['remaining'], self.remaining)
        self.l0.update(ledger['l0'])
        self.after = event['ns']
        return data

    def opened(self, mode):
        self.feedback()
        feedback = self.last_ns
        value = self.take('ms148_opened')
        require(value['started_ns'] <= self.last_started <= feedback
                <= value['started_ns'] + value['elapsed_ns'] <= value['ns'], 'startup clock')
        equal(value['mode'], mode)
        equal(value['ready'], {'ready': self.state['cut']})
        equal(value['lineage'], self.state['lineage'])
        self.observe(mode)
        if mode == 'resume':
            self.cold.append(value['elapsed_ns'])
            self.current()

    def current(self, *, snapshot=False):
        if self.client:
            prior = self.last_ns
            row = self.take('ms148_current')
            equal([row['sequence'], row['generation'], row['request']],
                  [self.state['sequence'], self.client, self.request])
            if snapshot:
                # The producer records its registration start after the first Ack.
                return prior, row
            check_age(self.registered_ns, prior, row)

    def control(self, operation, result):
        prior = self.last_ns
        row = self.take('ms140_fault_control')
        self.wal.append((prior, row['ns']))
        self.request += 1
        equal([row['operation'], row['request'], row['slot'], row['outcome']],
              [operation, self.request, 0, result])
        return row

    def delivery(self, snapshot):
        event = self.take('ms140_fault_applied')
        equal([event['boundary'], event['snapshot'], event['slot'], event['replay'], event['rows']],
              [boundary(self.state), snapshot, 0, False, len(self.bag)])
        self.control('ack', 'acked')
        self.observe('register' if snapshot else 'ack', 3 if snapshot else 1)
        return self.current(snapshot=snapshot)

    def register(self):
        require(self.arm != 'ordinary', 'unexpected client')
        if self.client:
            require(5 * 10**9 <= self.last_ns - self.registered_ns < 55 * 10**9,
                    'lease rotation outside the supervised interval')
            self.control('cancel', 'cancelled')
        else:
            self.written('grant')
        self.client += 1
        lower = self.last_ns
        registration = len(self.wal)
        response = self.control('register', 'registered')
        equal(response['generation'], self.client)
        prior, snapshot = self.delivery(True)
        row = self.take('ms148_registered')
        started = row['started_ns']
        require(type(started) is int and lower <= started <= response['ns'], 'invalid registration time')
        self.wal[registration] = (started, response['ns'])
        check_age(started, prior, snapshot)
        self.registered_ns = started
        equal([row['generation'], row['stale_denied'], row['sequence']],
              [self.client, self.client - 1, self.state['sequence']])

    def lifecycle(self):
        require((self.arm == 'lifecycle' or self.special == 'retirement') and self.phase < 3, 'unexpected operation')
        threshold = (self.prefix * self.phase // 3 if self.prefix else (0, 2731, 5462)[self.phase])
        require((self.offers if self.prefix else self.debits) >= threshold, 'early lifecycle')
        cut = self.state['cut']
        earliest, latest, previous = self.last_ns, None, 0

        def command(text, status):
            nonlocal earliest, latest, previous
            prior = self.last_ns
            row = self.take('ms148_lifecycle')
            started, elapsed = row['started_ns'], row['elapsed_ns']
            require(type(started) is int and prior <= started <= row['ns'], 'lifecycle interval')
            require(type(elapsed) is int and previous <= elapsed < 20 * 10**9, 'lifecycle latency')
            # All commands measure from the same phase start. The elapsed sample
            # is taken between command dispatch and recording the reply.
            earliest = max(earliest, started - elapsed)
            latest = min(started if latest is None else latest, row['ns'] - elapsed)
            require(earliest <= latest, 'inconsistent lifecycle origin')
            previous = elapsed
            result = row['result']
            equal(row['command'], text)
            if status == 'pending' and result == {'status': 'rejected'}:
                self.observe('rejected')
                require(self.at('ms148_cutoff'), 'unaccounted refusal')
                return False
            equal([result['status'], result['operation']], [status, self.operations])
            if status == 'pending':
                equal(self.build_admission, True)
            if status != 'verified':
                self.wal.append((row['started_ns'], row['ns']))
            if status == 'cancelled':
                equal(result['reason'], 'operator')
            return True

        self.operations += 1
        if self.phase == 2:
            command(f'drop {self.operations} {self.generation} {cut}', 'dropped')
            self.generation = None
            self.observe('drop', 1)
            self.operations += 1
        if not command(f'build {self.operations} {self.generation or 0} {cut}', 'pending'):
            return
        self.observe('build', self.n + 1)
        if self.phase == 1:
            command(f'cancel {self.operations}', 'cancelled')
            self.observe('cancel', self.n + 1)
        else:
            manual = self.special in ('manual', 'retirement')
            if manual:
                command(f'verify {self.operations}', 'verified')
            readiness = self.take('ms148_tick')
            equal(readiness['manual'], manual)
            require(type(readiness['polls']) is int and 1 <= readiness['polls'] <= 200, 'verification polls')
            tick = readiness['result']
            equal([tick['operation'], tick['status'], tick['copied'], tick['retained']],
                  [self.operations, 'verified', self.n, 0])
            command(f'activate {self.operations} {cut}', 'active')
            self.generation = self.operations
            self.observe('activate', self.n + 1)
        self.current()
        require(self.last_ns - latest < 20 * 10**9, 'lifecycle deadline')
        self.phase += 1

    def update(self):
        equal(self.admission, 'available')
        ids = self.resources[-1]['budget']['spendable']
        require(ids['wal'] >= 1 if self.uninterrupted else
                ids['wal'] >= 8 and ids['sequence'] >= 135, 'unfunded offer')
        if self.arm == 'lifecycle' and self.window <= 3 and self.phase < 3:
            threshold = self.prefix * self.phase // 3 if self.prefix else (0, 2731, 5462)[self.phase]
            require((self.offers if self.prefix else self.debits) < threshold, 'missed lifecycle')
        self.offers += 1
        prior = self.last_ns
        row = self.take('ms148_offer')
        started = row['started_ns']
        require(type(started) is int and prior <= started <= row['ns'], 'offer interval')
        self.price_sample(row['fixture_product'], row['fixture_bytes'])
        seq = self.offers + 1
        key = 101
        customer = 2 if seq % 32 == 0 else 1
        cents = 300 if seq % 2 == 0 else 200
        fields = f'customer_id={customer}, amount={cents // 100}'
        if self.window == 4:
            start = self.crossings[-1]['sequence']
            position = seq - start - 1
            if start % 32 == 0:
                if position == 0:
                    customer, cents, fields = 1, 200, 'customer_id=1, amount=2'
                position -= 1
            if 0 <= position < 4:
                key = 101 + position % 2
                customer = 2 if position < 2 else 1
                cents = self.state['lineage']['images'][key - 104]['O'][2]
                fields = f'customer_id={customer}'
        regions = None
        if self.special in ('inert', 'keys'):
            ids = ([8 + self.offers] if self.special == 'inert' else
                   [1] if self.offers == 1 else [1, 2, *range(9, 23)])
            key = 'regions'
            fields = regions = [[i, f'R{self.offers-1:02d}-{i:028d}'] for i in ids]
        if self.special == 'contention':
            due = row['due_ns']
            require(type(due) is int and self.schedule_floor <= due <= started, 'scheduled offer clock')
            if self.schedule is None:
                self.schedule = due
            equal(due, self.schedule + (self.offers - 1) * 10**9)
            self.lateness.append(started - due)
        else:
            equal(row['due_ns'], None)
        equal([row['key'], row['fields'], row['sequence']], [key, fields, seq])
        debit, batch = self.oracle([key, customer, cents], regions)
        oracle_ns = self.last_ns
        self.feedback()
        feedback_ns = self.last_ns
        observed = self.observe('data', debit)
        read_ns = self.last_ns
        equal([observed['wal_rows'], observed['batch_rows']], [debit, batch])
        if self.client:
            self.delivery(False)
        self.debits += debit
        self.total += debit
        result = self.take('ms148_verified')
        self.price_sample(result['fixture_product'], result['fixture_bytes'])
        writes = 1 + int(bool(self.client))
        key_bytes = len(f'ms147-v1/{self.run.bucket.name}/wal/{0:020}.sst'.encode())
        require(result['fixture_product'] - row['fixture_product'] >= writes
                and result['fixture_bytes'] - row['fixture_bytes'] >= writes * (768 + 3 * key_bytes),
                'missing per-offer WAL cost')
        equal([result['cut'], result['sequence'], result['debit'], result['remaining']],
              [self.state['cut'], seq, debit, self.remaining])
        require(row['ns'] <= oracle_ns <= started + result['capture_ns']
                <= feedback_ns <= started + result['feedback_ns'] <= read_ns
                <= started + result['read_ns'] <= result['done_ns'] <= result['ns'],
                'invalid transaction timing')
        equal(started + result['elapsed_ns'], result['done_ns'])
        require(0 < result['source_commit_unix_ns'] <= result['verified_unix_ns'] + 100_000_000,
                'invalid PostgreSQL commit timestamp')
        self.times.append(result['elapsed_ns'])
        self.publish.append(result['read_ns'])
        equal(result['continuation_ns'] is not None, self.awaiting is not None)
        if self.awaiting is not None:
            equal(result['continuation_ns'], result['done_ns'] - self.awaiting)
            require(row['ns'] < result['done_ns'] <= result['ns'], 'service to continuation latency')
            self.continuation.append(result['continuation_ns'])
            self.awaiting = None
        if self.stopped is not None:
            require(self.stopped < row['ns'] < result['done_ns'] <= result['ns'], 'downtime interval')
            self.downtime += result['done_ns'] - self.stopped
            self.stopped = None
        if regions:
            sample = self.take('ms148_affected')
            equal([sample['keys'], sample['access']['copied_images']], [ids, 0])
        if self.special == 'l0':
            self.observe('flush')
        if self.debits >= 8192 and not self.at('ms148_cutoff'):
            require(self.window <= 3 and (self.arm != 'lifecycle' or self.phase == 3),
                    'unexpected window crossing')
            self.service('window')
            crossing = self.take('ms148_crossing')
            retired = set(crossing['retired'])
            equal(crossing['sequence'], seq)
            selected = set(self.last_compacted)
            require(retired and retired <= self.deleted & self.l0 and selected - self.window_compacted,
                    'no witnessed L0 retirement')
            self.window_compacted = selected
            self.crossings.append(dict(sequence=seq, debits=self.debits, retired=len(retired)))
            self.window += 1
            self.phase = self.debits = 0
            self.l0.clear()
            self.deleted.clear()

    @staticmethod
    def exposure(live, confirmed, dispatched):
        require(len(live) == len(confirmed) == len(dispatched) == 2 and all(
            0 <= v and 0 <= b <= a for v, a, b in zip(live, dispatched, confirmed)), 'exposure counters')
        return [v + a - b for v, a, b in zip(live, dispatched, confirmed)]

    def settle(self, reason):
        flush = self.take('ms148_flush')
        equal([flush['reason'], flush['result']['cut']], [reason, self.state['cut']])
        attempts = probes = 0
        while self.at('ms148_collection'):
            poll = self.take('ms148_collection')
            equal([poll['attempt'], poll['result']['cut']], [attempts, self.state['cut']])
            if reason not in ('interruption', 'restoration'):
                if self.priced_collections is None:
                    self.priced_collections = 'probe' in poll
                for field in ('probe', 'fixture_product', 'fixture_bytes'):
                    equal(field in poll, self.priced_collections)
                if self.priced_collections:
                    require(type(poll['probe']) is bool, 'probe flag')
                    self.price_sample(poll['fixture_product'], poll['fixture_bytes'])
            if poll.get('probe'):
                require(attempts < 5 and not probes, 'extra reference probe')
                probes += 1
            attempts += 1
        require(1 <= attempts <= 9, 'collection count')
        event = self.take('ms148_settled')
        equal(event['reason'], reason)
        refs, inventory = event['refs'], event['inventory']
        equal(inventory, poll['inventory'])
        proof.check_id_highwater_sample(refs)
        if self.startup is not None:
            equal(refs['head']['writer_epoch'], self.epoch)
            require(refs['head']['id'] > self.startup[1], 'manifest did not fence prior writer')
        required = proof.reference_keys(self.run, refs) | active_metadata(self.run, refs)
        equal(event['protected'], sorted(required))
        equal(event['unused'], sorted(inventory.keys() - required))
        equal([event['pending'], event['eligible']], [[], []])
        cutoff = proof.gc_cutoff_ms(refs['gc'], event['gc_now_ms'])
        equal(event['cutoff_ms'], cutoff)
        for key in event['unused']:
            if '/compacted/' in key:
                require(cutoff is not None and proof.ulid_timestamp_ms(Path(key).stem) >= cutoff,
                        'eligible compaction debt')
        count, size = len(inventory), sum(inventory.values())
        equal(event['historical'], count < 18 and size < 13 * (1 << 18))
        if attempts < 6:
            require(poll.get('probe') is True and event['historical'] and not event['unused']
                    and refs['protected'] == [] and refs['head'].get('checkpoints') == []
                    and refs['inventory']['verified_suffix_files'] == 0
                    and all(job['status'] == 'Completed' for job in refs['gc']['compactions']),
                    'unproven early settlement')
            equal([poll['result'][k] for k in ('wal', 'replay_after', 'objects', 'bytes')],
                  [1, refs['head']['replay_after_wal_id'], count, size])
        require(count <= 64 and size <= 8 << 20 and required <= inventory.keys()
                and 0 < event['elapsed_ns'] <= 12 * 10**9, 'unsettled storage')
        self.settled.append([reason, count, size, event['historical']])
        require(len(self.settled) <= 120 and len(self.settled) - self.services <= 96,
                'settlement cap')
        self.collection.append(event['elapsed_ns'])
        self.verified_rows.append(dict(epoch=self.epoch, charged=8192 - self.remaining,
                                       startup=self.startup,
                                       selected_with_suffix=8192 - refs['verified_remaining'],
                                       verified_suffix_files=refs['inventory']['verified_suffix_files'],
                                       manifest=refs['head']['id'], l0=len(refs['head']['l0']),
                                       runs=len(refs['head']['compacted'])))
        self.last_compacted = [v['sst']['id'] for run in refs['head']['compacted'] for v in run['sst_views']]
        self.compacted = bool(self.last_compacted)
        if self.workers:
            require(flush['started_ns'] <= flush['ns'] <= poll['ns']
                    <= flush['started_ns'] + event['elapsed_ns'] <= event['ns'], 'settlement clock')
            wal = max(int(Path(k).stem) for k in inventory if '/wal/' in k)
            equal([wal, refs['inventory']['last_wal_id']],
                  [refs['head']['replay_after_wal_id'] + refs['inventory']['verified_suffix_files']] * 2)
            for category, key in (('manifest', 'manifest_revision'), ('compactions', 'compactions_revision')):
                latest = max(int(Path(k).stem) for k in inventory if f'/{category}/' in k)
                equal(latest, refs['inventory'][key])
            require(poll['ns'] <= event['listing_started_ns'] <= event['listing_done_ns'] <= event['ns'],
                    'settlement inventory clock')
            self.checkpoints.append((event['mutation_count'], inventory, event['listing_done_ns']))
            prior = self.resources[-1]['budget']
            lower = event['confirmed_before']
            require(all(a <= b for a, b in zip(prior['confirmed'], lower)), 'confirmation reset')
            if reason == 'window':
                self.window_settlements.append(event['elapsed_ns'])
                require(not self.prior_debt.intersection(inventory), 'prior-window debt')
                self.prior_debt = set(event['unused'])
            if reason in ('pressure', 'before-build'):
                trigger = flush['trigger']
                equal(trigger['confirmed'], prior['confirmed'])
                require(all(a <= b for a, b in zip(prior['dispatched'], trigger['dispatched'])),
                        'dispatch reset')
                objects, cost = self.exposure(**trigger)
                pressure = objects >= 384 or cost >= 80 << 20
                require(pressure if reason == 'pressure' else
                        not pressure and (objects > 60 or cost >= 28 << 20), 'intervention trigger')
                if self.stopped is None:
                    self.stopped = flush['started_ns']
            self.verified_rows[-1].update(unused=len(event['unused']),
                                          unused_bytes=sum(inventory[k] for k in event['unused']))
        self.verified = refs['verified_remaining']
        require(self.remaining <= self.verified <= self.max_remaining(), 'selected version debt')
        self.observe('settled')
        require(self.last_ns - flush['started_ns'] <= 12 * 10**9, 'late settlement exposure')
        if self.workers:
            after = self.resources[-1]['budget']
            require(all(a <= b for a, b in zip(lower, after['confirmed'])), 'late confirmation')
            exposure = self.exposure([count, size], lower, after['dispatched'])
            require(exposure[0] <= 64 and exposure[1] <= 8 << 20, 'settled exposure ceiling')
            self.verified_rows[-1]['exposure'] = exposure
        self.current()
        return refs

    def reconcile(self):
        while self.checkpoints and self.checkpoints[0][0] == sum(self.mutations.values()):
            _, snapshot, at = self.checkpoints.popleft()
            require(self.last_mutation <= at, 'unsettled mutation')
            equal(self.inventory, snapshot)

    def close(self, *, final=False):
        if not final:
            high = self.take('child_high_water')
            require(self.rss <= high['cumulative_peak_rss_bytes'] <= 384 << 20
                    and high['cumulative_peak_rss_bytes'] > 0
                    and self.cpu <= high['cumulative_child_cpu_seconds'], 'worker resource evidence')
            self.rss, self.cpu = high['cumulative_peak_rss_bytes'], high['cumulative_child_cpu_seconds']
        row = self.take('ms140_store_close')
        self.reconcile()
        equal(row['truncated'], False)
        prefix = f'ms147-v1/{self.run.bucket.name}/'
        require(all(k.startswith(prefix) and type(size) is int and size >= 0
                    for k, size in row['inventory'].items()), 'foreign inventory')
        successful = [m['request_bytes'] for m in row['mutations'] if m['method'] == 'PUT' and confirmed(m)]
        if not final and self.resources and self.resources[-1]['epoch'] == self.epoch:
            count, size = self.resources[-1]['budget']['confirmed']
            require(count <= len(successful) and size <= sum(successful), 'missing confirmed writes')
        # Proxy dispatch order is recorded, but a revalidation conflict may
        # finish before a concurrent successful metadata create.
        winners = {}
        for mutation in row['mutations']:
            require(mutation['outcome'] == 'response' and mutation['delivery'] == 'delivered'
                    and self.last_started <= mutation['started_ns'] <= mutation['ended_ns'] <= row['ns'],
                    'unreconciled request')
            self.last_started = mutation['started_ns']
            if mutation['method'] == 'PUT' and confirmed(mutation):
                key, = mutation['keys']
                if '/manifest/' in key or '/compactions/' in key:
                    require(key not in winners, 'duplicate immutable metadata')
                    winners[key] = mutation
        for mutation in sorted(row['mutations'], key=lambda m: m['ended_ns']):
            self.last_mutation = max(self.last_mutation, mutation['ended_ns'])
            method = mutation['method']
            self.mutations[method] += 1
            keys = mutation['keys']
            require(method in ('PUT', 'DELETE', 'MULTI_DELETE') and keys
                    and all(k.startswith(prefix) for k in keys), 'foreign mutation')
            self.price += 512 + sum(256 + 3 * len(k.encode()) for k in keys)
            if method == 'PUT' and not confirmed(mutation):
                key, = keys
                require(mutation['status'] == 412 and ('/manifest/' in key or '/compactions/' in key),
                        'unresolved PUT')
                winner = winners.get(key)
                if (winner and winner['started_ns'] <= mutation['ended_ns']
                        and winner['ended_ns'] >= mutation['started_ns']):
                    require(all(mutation[k] in ({key: None}, {key: winner['request_bytes']})
                                for k in ('before', 'after')), 'conflict evidence')
                else:
                    require(key in self.inventory, 'conflict without object')
                    equal(mutation['before'], {key: self.inventory[key]})
                    equal(mutation['after'], mutation['before'])
                self.reconcile()
                continue
            equal(mutation['before'], {k: self.inventory.get(k) for k in keys})
            if method == 'PUT':
                key, = keys
                require(0 <= mutation['request_bytes'] <= 2 << 20, 'invalid object size')
                self.inventory[key] = mutation['request_bytes']
            else:
                for key in keys:
                    self.inventory.pop(key, None)
            equal(mutation['after'], {k: self.inventory.get(k) for k in keys})
            self.reconcile()
            if method == 'PUT' and '/wal/' in keys[0] and mutation['request_bytes']:
                key, = keys
                wal_id = int(Path(key).stem)
                require(confirmed(mutation) and wal_id > self.wal_id and self.wal
                        and mutation['before'][key] is None
                        and mutation['after'][key] == mutation['request_bytes'] <= 1 << 20,
                        'unexpected or ambiguous WAL PUT')
                start, end = self.wal.popleft()
                require(start <= mutation['started_ns'] <= mutation['ended_ns'] <= end, 'WAL ordering')
                self.wal_id = wal_id
                self.wal_bytes += mutation['request_bytes']
            if method in ('DELETE', 'MULTI_DELETE'):
                require(confirmed(mutation), 'failed deletion')
                for k in keys:
                    require(mutation['after'][k] is None and k not in row['inventory'],
                            'object not retired')
                    if '/compacted/' in k and mutation['before'][k]:
                        self.deleted.add(Path(k).stem)
        require(not self.wal and not self.checkpoints, 'missing WAL or settlement inventory')
        equal(self.inventory, row['inventory'])
        stats = row['stats']
        if self.upstream is not None:
            self.upstream = check_upstream(stats, self.upstream)
        else:
            require('upstream_sends' not in stats, 'unexpected transport')
        budget = stats['request_budget']
        counters = ('product', 'control', 'cleanup', 'total')
        require(all(type(budget[k]) is int and budget[k] >= self.previous.get(k, 0) for k in counters)
                and budget['total'] == budget['product'] + budget['control']
                and budget['control'] >= budget['cleanup']
                and budget['control'] - budget['cleanup'] >= self.previous.get('control', 0)
                    - self.previous.get('cleanup', 0)
                and not any(budget[k] for k in ('refused', 'product_stopped', 'control_stopped')),
                'request conservation')
        self.previous = budget
        self.price_sample(budget['product'], self.price)
        equal(stats['requests'], sum(v['requests'] for v in stats['operations'].values()))
        require(sum(self.mutations.values()) <= stats['requests'] <= budget['product']
                and not any(stats[k] for k in (
                    'failed_deletes', 'containment_stops', 'transport_failure_total', 'operations_inflight'))
                and 0 <= stats['live_count'] <= stats['peak_count'] < 768
                and 0 <= stats['live_bytes'] <= stats['peak_bytes'] < 48 << 20,
                'store accounting')
        for name in ('PUT', 'DELETE', 'MULTI_DELETE'):
            equal(self.mutations[name], stats['operations'].get(name, {}).get('requests', 0))
        equal([stats['live_count'], stats['live_bytes']], [len(row['inventory']), sum(row['inventory'].values())])
        return stats

    def service(self, reason):
        self.services += 1
        require(self.services <= 24 and not self.uninterrupted, 'service cap or schedule')
        if reason == 'prefix':
            self.prefix_services += 1
            require(self.prefix and self.offers == self.prefix // 2 and self.prefix_services == 1,
                    'misplaced prefix service')
        if reason == 'l0':
            require(self.special == 'l0' and self.offers == 0, 'misplaced L0 service')
        require(self.awaiting is None, 'extra service without a continued offer')
        start = self.take('ms148_service')
        if reason == 'projection':
            ids = self.resources[-1]['budget']['spendable']
            build, drop = start['build'], start['drop']
            require(not build or self.arm == 'lifecycle' and drop == (self.phase == 2),
                    'unregistered build projection')
            projection = 2 * self.n + 781 + int(drop) if build else 129
            require(self.remaining <= 1024 or self.remaining < projection or self.admission != 'available'
                    or build and not self.build_admission or ids['wal'] < 8 or ids['sequence'] < 135,
                    'unnecessary projection service')
        self.awaiting = start['started_ns']
        require(self.awaiting <= start['ns'], 'service interval')
        if self.stopped is None:
            self.stopped = self.awaiting
        equal([start['reason'], start['remaining']], [reason, self.remaining])
        if self.at('ms148_current'):
            self.current()
            self.register()
        refs = self.settle(reason)
        self.close()
        excluded = self.take('ms148_excluded')
        equal(excluded['epoch'], self.epoch)
        slot = excluded['slot']
        equal([slot['active'], slot['confirmed']], [False, self.state['cut']])
        recovery = refs['recovery']
        if recovery['continuation'] == 'High' or recovery['ready_tail'] == 896:
            before_drain = self.inventory.copy()
            self.start('drain')
            result = self.take('drain_result')
            equal([result['continuation_before'], result['files'], result['owner_epoch_before'],
                   result['manifest_epoch_before'], result['epoch']],
                  [recovery['continuation'], refs['inventory']['verified_suffix_files'],
                   self.epoch, self.epoch, self.epoch + 1])
            self.epoch = result['epoch']
            self.close()
            evidence = self.take('drain_inventory')
            equal([evidence['fault'], evidence['before'], evidence['after']],
                  [None, before_drain, self.inventory])
        self.start('resume')
        self.opened('resume')
        resumed = self.last_ns
        result = self.take('ms148_resumed')
        require(resumed <= self.awaiting + result['elapsed_ns'] <= result['ns'], 'resume clock')
        equal(result['remaining'], self.remaining)
        self.pauses.append(result['elapsed_ns'])

    def special_observation(self):
        self.special_observations += 1
        equal(self.special_observations, 1)
        if self.special == 'timeout':
            equal(self.build_admission, True)
            self.written('build')
            self.observe('build', self.n + 1)
            prior = self.last_ns
            event = self.take('ms148_timeout')
            self.wal.append((prior, event['ns']))
            status = event['status']
            equal([status['status'], status['reason'], status['operation']], ['cancelled', 'timeout', 1])
            require(event['elapsed_ns'] >= 20 * 10**9, 'early timeout')
            self.observe('timeout', self.n + 1)
            self.current()
        else:
            equal(self.special, 'retirement')
            self.written('protect')
            self.observe('protect', 1)
            self.written('grant')
            self.written('register')
            bag = [[*key, n] for key, n in sorted(self.bag.items())]
            equal(self.take('ms140_client_bags')['bags'], {'view': bag})
            self.written('ack')
            self.observe('register', 3)
            self.written('drop')
            self.generation = None
            self.observe('drop', 1)
            event = self.take('ms148_sealed')
            equal([event['before'], event['pin']['rows'], event['pin']['cut']], [1, bag, self.state['cut']])
            self.written('unsubscribe')
            self.observe('unsubscribe', 1)
            equal(self.build_admission, True)
            self.written('build')
            self.observe('build', self.n + 1)
            self.written('activate')
            self.generation = 3
            self.observe('activate', self.n + 1)
            self.written('release')
            self.observe('release', 1)

    def reduce(self, expected):
        fixture = self.take('fixture_start')
        clock = self.take('ms140_clock')
        check_clock(clock)
        equal(self.take('ms140_store_open')['inventory'], {})
        equal(self.take('ms140_commit_clock')['enabled'], True)
        pin = self.take('fixture_pin')
        equal([pin['source_revision'], pin['binary_sha256'], pin['postgresql_version'],
               pin['postgresql_settings_sha256'], pin['silo_image'], pin['starting_inventory']],
              [fixture['revision'], fixture['binary_sha256'], '180007', PG_SETTINGS,
               proof.SILO_IMAGE, {}])
        spec = self.take('ms148_start')
        check_registration(expected, fixture, pin, spec)
        self.max_workers = pin['max_workers']
        self.n, self.arm, self.prefix = spec['size'], spec['arm'], spec['prefix']
        self.after = spec['ns']
        self.special = spec['control']
        short = bool(self.special or self.prefix)
        # The first registered long histories predate listener-local reuse.
        if not short and expected.revision != '555f42de7e12014fc7c4dae24d838355e70f758a':
            self.upstream = {}
        extended = self.special in ('manual', 'contention') or (
            not self.special and self.arm == 'lifecycle' and not spec['uninterrupted']
            and (self.prefix == 96 or (self.n == 1024 and self.prefix in (12, 32))))
        limits = [16504, 20, 300] if extended else [8192, 20, 180]
        equal([pin['max_requests'], pin['max_workers'], pin['max_seconds']],
              limits if short else [1050624, 64, 5400])
        if self.special:
            arm, sizes, prefix = CASES[self.special]
            require(self.n in sizes and self.arm == arm and self.prefix == prefix, 'control identity')
        self.uninterrupted = spec['uninterrupted']
        self.run = SimpleNamespace(case='ms140', ms147=True, bucket=SimpleNamespace(name=pin['bucket']))
        equal([spec['namespace'], spec['query'], spec['bucket'], spec['interrupt']],
              ['ms147-v1', SQL[3], pin['bucket'], None])
        require(self.n in (32, 256, 1024) and self.arm in ('ordinary', 'delivery', 'lifecycle')
                and self.prefix in (None, 12, 32, 96), 'unsupported campaign profile')
        self.remaining = 8192 - self.n - (50 if self.special == 'orders' else 7)
        self.start('init')
        slot = self.take('slot_initial')
        self.oracle()
        equal([slot['slot'], slot['confirmed']], ['wfslot', self.state['cut']])
        # Initial replication feedback can still be in flight. opened() requires convergence.
        require(len(slot['positions']) == 3 and all(
            v is None or 0 <= v <= self.state['cut'] for v in slot['positions']), 'initial feedback')
        require(self.state['source'].endswith(f":wfslot:{self.state['cut']}"), 'wrong source slot')
        self.opened('init')
        if self.arm != 'ordinary':
            self.register()
            self.schedule_floor = self.last_ns
        terminal_settled = False
        while not self.at('ms148_final'):
            if self.at('ms148_current'):
                self.current()
                if self.at('ms148_final'):
                    break
                self.register()
            elif self.at('ms148_lifecycle'):
                self.lifecycle()
            elif self.at('ms148_written') and self.special:
                self.special_observation()
            elif self.at('ms148_offer'):
                self.update()
            elif self.at('ms148_service'):
                require(self.row['reason'] in ('prefix', 'projection', 'l0'), 'unexpected service')
                self.service(self.row['reason'])
            elif self.at('ms148_flush'):
                reason = self.row['reason']
                terminal = 'prefix' if self.prefix else self.special or 'continuation'
                require(not self.uninterrupted and reason in ('before-build', 'pressure', terminal),
                        'unexpected pause')
                self.settle(reason)
                if reason == terminal:
                    terminal_settled = True
                    self.current()
                    require(self.at('ms148_final'), 'misplaced terminal settlement')
            elif self.at('ms148_limits') or self.at('ms148_cutoff'):
                limited = self.at('ms148_limits')
                if limited:
                    self.take('ms148_limits')
                stop = self.take('ms148_cutoff')
                self.reason = stop['reason']
                equal(limited, self.reason == 'fixture headroom')
                equal([stop['remaining'], stop['data_admission'], stop['build_admission']],
                      [self.remaining, self.admission, self.build_admission])
                if self.reason.startswith('data admission refused'):
                    require(self.admission != 'available', 'fabricated refusal')
                if self.reason == 'Build version admission refused':
                    equal(self.build_admission, False)
                self.current()
                break
            elif self.at('ms148_disk'):
                self.take('ms148_disk')
            else:
                raise AssertionError(f"unexpected event {self.row['event'] if self.row else 'end'}")
        require(self.reason or self.uninterrupted or terminal_settled, 'missing terminal settlement')
        final = self.take('ms148_final')
        equal(final['remaining'], self.remaining)
        elapsed = final['ns'] - spec['ns']
        require(0 < elapsed <= pin['max_seconds'] * 10**9 and self.offers <= 30_000, 'history cap')
        if self.reason:
            equal(final['outcome'], 'incomplete')
        elif self.prefix:
            equal([final['outcome'], self.offers, self.phase],
                  ['prefix', self.prefix, 3 if self.arm == 'lifecycle' else 0])
            if not self.uninterrupted:
                require(self.prefix_services == 1 and self.settled[-1][0] == 'prefix', 'missing prefix restart')
        elif self.special:
            wanted = {'inert': 32, 'keys': 2, 'timeout': 0, 'retirement': 0}
            equal(final['outcome'], 'control')
            equal(self.special_observations, int(self.special in ('timeout', 'retirement')))
            equal(self.phase, int(self.special in ('keys', 'inert', 'retirement')))
            equal(self.settled[-1][0], self.special)
            if self.special == 'l0':
                require(len(self.l0) >= 4 and self.compacted and self.services == 1, 'missing L0 trigger')
            else:
                equal(self.offers, wanted[self.special])
                equal(self.generation, {'timeout': None, 'retirement': 3}.get(self.special, 1))
        else:
            equal([final['outcome'], len(self.crossings)], ['three windows', 3])
            require(self.state['sequence'] == self.crossings[-1]['sequence'] + 33
                    and self.settled[-1][0] == 'continuation', 'missing continuation')
        self.close()
        dropped = self.take('dropped')
        equal([dropped['slot'], dropped['cut']], ['wfslot', self.state['cut']])
        require(dropped['ns'] - clock['ns'] < pin['max_seconds'] * 10**9, 'scenario deadline')
        stats = self.close(final=True)
        if self.upstream is not None:
            require(self.upstream['reused'] > 0, 'no upstream reuse')
        teardown = self.take('silo_teardown')
        stop = self.take('silo_stop')
        network = self.take('silo_network_teardown')
        silo = pin['silo']
        equal([teardown['container_id'], teardown['removed'], stop['container_id'], stop['returncode'],
               network['network_id'], network['removed']],
              [silo['container_id'], True, silo['container_id'], 0, silo['network_id'], True])
        equal(self.take('cleanup_verified')['fixture_id'], fixture['fixture_id'])
        end = self.take('ms148_complete')
        equal([end['stats'], end['mutations'], end['mutation_bytes'], end['outcome']],
              [stats, sum(self.mutations.values()), self.price, final['outcome']])
        budget = stats['request_budget']
        require(self.row is None and budget['product'] <= 1048576
                and budget['control'] - budget['cleanup'] <= 1792 and budget['cleanup'] <= 256
                and self.price <= 256 << 20 and end['mutations'] <= 262144, 'fixture accounting')
        if short:
            require(budget['product'] <= limits[0] - 120 and budget['control'] - budget['cleanup'] <= 88
                    and budget['cleanup'] <= 32 and self.price <= 4 << 20
                    and end['mutations'] <= 8192 and end['ns'] - fixture['ns'] <= 480 * 10**9, 'short budget')
        if self.stopped is not None:
            require(self.reason, 'service without verified continuation')
            self.downtime += final['ns'] - self.stopped
        require(0 <= self.downtime <= elapsed, 'downtime')
        ratio = (self.window_settlements[2] / self.window_settlements[0]
                 if len(self.window_settlements) == 3 and self.window_settlements[0] else None)
        return dict(control=self.special, lateness_ns=distribution(self.lateness),
                    downtime_ns=self.downtime, downtime_fraction=self.downtime / elapsed,
                    window_settlements_ns=self.window_settlements, third_over_first=ratio,
                    peak_rss_bytes=self.rss, child_cpu_seconds=self.cpu, resources=self.resources,
                    missed_slots=sum(t >= 10**9 for t in self.lateness), workers=self.workers,
                    size=self.n, arm=self.arm, prefix=self.prefix, uninterrupted=self.uninterrupted,
                    daemon=spec['daemon'], revision=pin['source_revision'], tree=pin['source_tree_sha256'],
                    binary=pin['binary_sha256'], outcome=end['outcome'], cutoff=self.reason,
                    offers=self.offers, ordinary_rows_including_continuation=self.total,
                    windows=self.crossings, settled=self.settled, services=self.services,
                    settlements=len(self.settled), online_collections=len(self.settled) - self.services,
                    registrations=self.client, requests=budget, mutation_bytes=self.price,
                    versions=self.versions, barriers=self.verified_rows,
                    offer_to_verified_read_ns=distribution(self.publish),
                    collection_ns=distribution(self.collection),
                    mutations=end['mutations'], wal_put_bytes=self.wal_bytes, historical_request_fit=(
                        budget['product'] <= 8072 and budget['control'] - budget['cleanup'] <= 88
                        and budget['cleanup'] <= 32 and self.price <= 4 << 20 and end['mutations'] <= 8192),
                    peak=[stats['peak_count'], stats['peak_bytes']], elapsed_ns=elapsed,
                    offers_per_second=self.offers * 10**9 / elapsed, verified_ns=distribution(self.times),
                    service_ns=distribution(self.pauses), cold_ns=distribution(self.cold),
                    service_to_next_verified_ns=distribution(self.continuation))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('sha256')
    args = registration(parser)
    result = Replay(records(args.trace, args.sha256, long=not (args.control or args.prefix))).reduce(args)
    print(json.dumps(dict(result, sha256=args.sha256), sort_keys=True))


if __name__ == '__main__':
    main()

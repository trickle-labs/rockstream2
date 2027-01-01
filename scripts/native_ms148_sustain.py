"""One bounded MS-148 history on a new PostgreSQL/Silo fixture. Never resume a trace."""
import argparse
import hashlib
import os
import shutil
import signal
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager, redirect_stdout
from pathlib import Path

from native_lifecycle_fixture import base, fixture, replacement as proof
from native_ms130_oracle import snapshot, verify_view
from native_ms140_costs import active_metadata, confirmed
from native_ms140_faults import Subscription
from native_ms140_oracle import sales
from native_ms145_diagnostic import check_exclusion, Q4_SQL, serialize_bag, validate_output_path
from native_ms147_diagnostic import seed_unmatched_customers_sql
import native_ms148_controls as controls

equal, require = base.equal, proof.require
now = time.monotonic_ns
SECOND = 10**9
TRACE_BYTES = 1 << 30
OFFSETS = (0, 2731, 5462)


class Cutoff(Exception):
    """Measured stop at a complete boundary. Does not count as coverage."""


@contextmanager
def connection(root):
    """Keep the oracle and the writer in separate disposable PostgreSQL sessions."""
    child = subprocess.Popen(
        ['psql', '-XqAtw', '-v', 'ON_ERROR_STOP=1', '-h', root, '-p', '5432',
         '-U', 'postgres', '-d', 'postgres'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        env={'PATH': os.environ['PATH'], 'LC_ALL': 'C', 'TZ': 'UTC'},
    )

    def sql(script):
        signal.alarm(10)
        try:
            print(script.rstrip().rstrip(';') + ';\n\\echo MS148_END', file=child.stdin, flush=True)
            lines = []
            for _ in range(4):
                line = child.stdout.readline(128 << 10)
                require(line.endswith('\n'), 'missing or truncated SQL result')
                if line == 'MS148_END\n':
                    return ''.join(lines).strip()
                lines.append(line)
            raise AssertionError('unexpected multirow result')
        finally:
            signal.alarm(0)

    try:
        equal(sql('SHOW server_version_num'), '180007')
        yield sql
        child.stdin.close()
        equal(child.wait(timeout=5), 0)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        child.stdin.close()
        child.stdout.close()


def data_rows(prior, state):
    """Debit distinct physical keys once, even when deleted then put in one batch."""
    changed = sales(prior).keys() ^ sales(state).keys()
    regions = {row[0] for row in changed}
    require(1 <= len(regions) <= 2, 'unexpected Sales changes')
    # Order image, paired projection, head, and each changed Sales key.
    return 3 + len(regions), 4 + len(changed)


def ordinary(sequence):
    customer = 2 if sequence % 32 == 0 else 1
    amount = 3 if sequence % 2 == 0 else 2
    return 101, f'customer_id={customer}, amount={amount}'


def historical(inventory):
    return len(inventory) < 18 and sum(inventory.values()) < 13 * (1 << 18)


def early_candidate(stats, listing):
    # Limit the extra reference read to a single, already pruned candidate.
    return (historical(listing) and stats.get('wal') == 1
            and stats['objects'] == len(listing) and stats['bytes'] == sum(listing.values())
            and all(sum(f'/{directory}/' in key for key in listing) == 1
                    for directory in ('manifest', 'compactions')))


class History:
    def __init__(self, run, args, directory, writer, trace):
        self.run, self.args, self.writer, self.trace = run, args, writer, trace
        self.directory = directory
        self.control = getattr(args, 'control', None)
        self.due = None
        self.client = None if args.arm == 'ordinary' else Subscription(
            0, run.ms140_credentials[0], directory, proof)
        self.worker = ExitStack()
        self.n = args.size
        self.window = 1
        self.state = self.generation = self.service_start = None
        self.registered = self.epoch = self.services = self.offers = self.debits = 0
        self.remaining = 8192 - self.n - (50 if self.control == 'orders' else 7)
        self.settlements = 0
        self.l0 = set()
        self.window_compacted = set()
        self.offset = 0

    def record(self, event, **fields):
        if event in ('offer', 'verified', 'collection') and not getattr(self.args, 'interrupt', None):
            bucket = self.run.bucket
            fields['fixture_product'] = bucket.request_budget.stats()['product']
            fields['fixture_bytes'] = bucket.mutation_bytes
        proof.record('ms148_' + event, window=self.window, offers=self.offers,
                     debits=self.debits, services=self.services, **fields)

    def written(self, operation, action):
        # Bind special controls without logging commands that contain credentials.
        started = now()
        result = action()
        self.record('written', operation=operation, started_ns=started)
        return result

    def max_remaining(self):
        # At least one head, catalog, each live image, paired projection and Sales key.
        return 8192 - 2 - self.n - len(self.state['orders']['rows']) - len(self.state['sales']['rows'])

    def observe(self, kind, *, debit=0, prior=None, pending=False):
        state = self.state
        bag = snapshot(self.run.sql, 4)
        value = self.ask('ledger')
        self.record('observed', kind=kind, value=value, q4=serialize_bag(bag))
        expected = {k: v for k, v in state.items() if k != 'lineage'}
        equal({key: value[key] for key in expected}, expected)
        require(value['queued'] == 0 and value['peak_queued'] <= 2
                and value['source_restart_lag'] <= 32 << 20, 'queue or source lag')
        verify_view(value['view'], query=4, generation=self.generation, plan='indexed',
                    cut=state['cut'], sequence=state['sequence'], bag=bag)
        ledger = value['ledger']
        data = ledger['data']
        equal(data['receipt'], state['lineage']['receipt'])
        equal(data['rows'], self.n)
        require(0 < data['bytes'] <= 65536, 'live source bytes')
        equal(ledger['budget']['terminal_wal'] is not None, kind == 'build' or pending)
        if kind in ('init', 'resume'):
            require(ledger['epoch'] > self.epoch, 'writer epoch did not advance')
            self.epoch = ledger['epoch']
            self.startup = ledger['startup_remaining'], ledger['startup_manifest']
            if not getattr(self.args, 'interrupt', None):
                self.compacted = ledger['startup_compacted']
            if kind == 'init':
                equal(self.startup, [8192, 0])
            elif not getattr(self.args, 'interrupt', None):
                self.remaining = self.startup[0]
            else:
                # Cold recovery can resolve an interrupted pending operation.
                self.remaining = ledger['remaining']
        equal((ledger['startup_remaining'], ledger['startup_manifest']), self.startup)
        equal(self.epoch, ledger['epoch'])
        if prior is not None:
            debit, batch = data_rows(prior, state)
            equal([data['wal_rows'], data['batch_rows']], [debit, batch])
        self.remaining -= debit
        equal(ledger['remaining'], self.remaining)
        require(0 <= self.remaining <= self.max_remaining(), 'version overdraft')
        self.admission = value['data_admission']
        self.build_admission = value['build_admission']
        self.storage = ledger['budget']
        self.ids = self.storage['spendable']
        self.l0.update(ledger['l0'])
        return debit

    def check_delivery(self):
        c = self.client
        if c and c.generation:
            equal(c.status(self.ask), {'status': 'Tail', 'generation': c.generation,
                                      'request': c.request, 'last': self.state['sequence']})
            equal(c.pull(self.ask), {'status': 'current'})
            require(c.client.cursor == c.ack_token and c.client.bag('sales') == sales(self.state),
                    'durable application diverged')
            self.record('current', sequence=self.state['sequence'], generation=c.generation,
                        request=c.request, age_ns=now() - self.registered)

    def rotate(self, threshold=30):
        c = self.client
        if not c or (c.generation and now() - self.registered < threshold * SECOND):
            return
        self.check_delivery()
        old = c.generation
        prior_cursor = c.ack_token
        if old:
            require(5 * SECOND <= now() - self.registered < 55 * SECOND, 'lease rotation interval')
            equal(c.mutate(self.ask, 'cancel'), {'status': 'cancelled'})
        else:
            if getattr(self.args, 'interrupt', None):
                result = self.ask('grant 0 1 1')
            else:
                result = self.written('grant', lambda: self.ask('grant 0 1 1'))
            equal(result, {'status': 'granted', 'revision': 1})
        self.registered = now()
        c.register(self.ask)
        equal(c.status(self.ask, generation=old), {'error': 'invalid identity'})
        if old:
            equal(self.ask(c.command('pull', token=prior_cursor, request=0, generation=old)),
                  {'error': 'invalid identity'})
        c.unit(self.ask, self.state, snapshot=True)
        c.ack(self.ask)
        self.observe('register', debit=3)
        self.check_delivery()
        self.record('registered', generation=c.generation, stale_denied=old,
                    sequence=self.state['sequence'], started_ns=self.registered)

    def open(self, fault=None, kill=False, *, pending=False, lag=False, delayed=False):
        mode = 'init' if self.state is None else 'resume'
        if self.control in ('manual', 'timeout', 'retirement'):
            fault = 'manual'
        start = now()
        self.ask, self.child = self.worker.enter_context(
            self.run.process(mode, fault=fault, kill=kill, delayed=delayed))
        ready = self.ask()
        if mode == 'init':
            self.state = self.run.snapshot()
        equal(ready, {'ready': self.state['cut']})
        self.run.feedback(self.state['cut'])
        lineage = self.ask('lineage')
        self.record('opened', mode=mode, ready=ready, lineage=lineage,
                    started_ns=start, elapsed_ns=now() - start)
        equal(lineage, self.state['lineage'])
        self.observe(mode, pending=pending)
        if self.client:
            self.client.reopen()
            if not lag:
                self.check_delivery()

    def lifecycle(self, phase):
        op = (self.window - 1) * 4 + phase + 1
        cut = self.state['cut']
        start = now()

        def command(text, status):
            started = now()
            answer = self.ask(text)
            self.record('lifecycle', command=text, result=answer, started_ns=started, elapsed_ns=now() - start)
            if status == 'pending' and answer == {'status': 'rejected'}:
                self.observe('rejected')
                raise Cutoff('Build refused')
            equal([answer['status'], answer['operation']], [status, op])
            return answer

        if phase == 2:
            command(f'drop {op} {self.generation} {cut}', 'dropped')
            self.generation = None
            self.observe('drop', debit=1)
            op += 1
        command(f'build {op} {self.generation or 0} {cut}', 'pending')
        self.observe('build', debit=self.n + 1)
        if phase == 1:
            equal(command(f'cancel {op}', 'cancelled')['reason'], 'operator')
            equal(self.ask(f'activate {op} {cut}'), {'status': 'rejected'})
            self.observe('cancel', debit=self.n + 1)
        else:
            manual = self.control in ('manual', 'retirement')
            if manual:
                command(f'verify {op}', 'verified')
            for poll in range(200):
                progress = self.ask('status')
                equal(progress['operation'], op)
                if progress['status'] == 'verified':
                    break
                equal(progress['status'], 'pending')
                time.sleep(0.01)
            self.record('tick', manual=manual, polls=poll + 1, result=progress)
            equal([progress['status'], progress['copied'], progress['retained']],
                  ['verified', self.n, 0])
            command(f'activate {op} {cut}', 'active')
            self.generation = op
            self.observe('activate', debit=self.n + 1)
        self.check_delivery()
        require(now() - start < 20 * SECOND, 'lifecycle deadline')

    def sample_storage(self):
        value = self.ask('ledger')
        ledger = value['ledger']
        equal([value['cut'], ledger['remaining'], ledger['epoch']],
              [self.state['cut'], self.remaining, self.epoch])
        return ledger['budget']

    @staticmethod
    def exposure(live, confirmed, dispatched):
        pending = [a - b for a, b in zip(dispatched, confirmed)]
        require(min(pending) >= 0, 'storage counters')
        return live[0] + pending[0], live[1] + pending[1]

    def settle(self, reason, *, trigger=None):
        if self.settlements >= 120 or self.settlements - self.services >= 96:
            raise Cutoff('settlement cap')
        self.settlements += 1
        start = now()
        bucket = self.run.bucket
        before = bucket.inventory()
        first = self.ask('maintain')
        equal(first['cut'], self.state['cut'])
        self.record('flush', reason=reason, started_ns=start, before=before, result=first,
                    trigger=trigger)
        probed = False
        for attempt in range(9):
            time.sleep(0.5)
            stats = self.ask('collect')
            equal(stats['cut'], self.state['cut'])
            listing = bucket.inventory()
            probe = attempt < 5 and not probed and early_candidate(stats, listing)
            self.record('collection', attempt=attempt, result=stats, inventory=listing, probe=probe)
            if not probe and attempt < 8 and (attempt < 5 or not historical(listing)):
                continue
            refs = self.ask('references')
            proof.check_id_highwater_sample(refs)
            required = proof.reference_keys(self.run, refs) | active_metadata(self.run, refs)
            if not probe:
                break
            probed = True
            # Early exit requires zero surplus, even inside the GC grace period.
            if (listing.keys() == required and not refs['protected']
                    and not refs['head']['checkpoints'] and not refs['inventory']['verified_suffix_files']
                    and stats['replay_after'] == refs['head']['replay_after_wal_id']
                    and all(job['status'] == 'Completed' for job in refs['gc']['compactions'])):
                break
        # The inventory can already reflect a concurrent PUT. Only confirmations
        # observed before the LIST are eligible to offset dispatches after it.
        confirmed_before = self.sample_storage()['confirmed']
        listing_started = now()
        current = bucket.inventory()
        mutation_count = len(bucket.mutation_events)
        listing_done = now()
        unused = current.keys() - required
        gc_now = time.time_ns() // 1_000_000
        cutoff = proof.gc_cutoff_ms(refs['gc'], gc_now)
        eligible = {k for k in unused if '/compacted/' in k and
                    (cutoff is None or proof.ulid_timestamp_ms(Path(k).stem) < cutoff)}
        deleted = {k for e in bucket.mutation_events if e['method'] in ('MULTI_DELETE', 'DELETE')
                   for k in e['keys']}
        pending = deleted & current.keys()
        self.record('settled', reason=reason, inventory=current, refs=refs, cutoff_ms=cutoff,
                    gc_now_ms=gc_now, mutation_count=mutation_count, confirmed_before=confirmed_before,
                    listing_started_ns=listing_started, listing_done_ns=listing_done,
                    pending=sorted(pending), protected=sorted(required), unused=sorted(unused),
                    eligible=sorted(eligible), historical=historical(current),
                    elapsed_ns=now() - start, stats=bucket.stats())
        require(not bucket.mutation_truncated and now() - start <= 12 * SECOND, 'settlement limit')
        require(current == listing and required <= current.keys(), 'reference protection')
        require(self.remaining <= refs['verified_remaining'] <= self.max_remaining(), 'selected versions')
        require(not pending and not eligible, 'deletion debt')
        require(len(current) <= 64 and sum(current.values()) <= 8 << 20, 'settled inventory ceiling')
        self.observe('settled')
        count, size = self.exposure([len(current), sum(current.values())], confirmed_before,
                                    self.storage['dispatched'])
        require(count <= 64 and size <= 8 << 20, 'settled exposure ceiling')
        require(now() - start <= 12 * SECOND, 'late settlement exposure')
        self.check_delivery()
        return refs, current

    def service(self, reason, *, build=False, drop=False):
        if self.services >= 24 or self.settlements >= 120:
            raise Cutoff('service cap')
        if self.service_start is not None:
            raise Cutoff('prior service did not fund a new offer')
        self.services += 1
        self.service_start = now()
        self.record('service', reason=reason, started_ns=self.service_start, remaining=self.remaining,
                    build=build, drop=drop)
        self.rotate(15)
        refs, current = self.settle(reason)
        self.worker.close()
        bucket = self.run.bucket
        require(self.run.last_drain_reconciled and not bucket.active()
                and not bucket.pending_puts and not bucket.unresolved_puts,
                'predecessor exclusion incomplete')
        status = self.run.slot_status()
        equal([status['active'], status['confirmed']], [False, self.state['cut']])
        self.record('excluded', slot=status, epoch=self.epoch)
        recovery = refs['recovery']
        if recovery['continuation'] == 'High' or recovery['ready_tail'] == 896:
            proof.drain_process(
                self.run, expected_files=refs['inventory']['verified_suffix_files'],
                expected_continuation=recovery['continuation'], expected_ready_tail=recovery['ready_tail'],
                expected_refs=refs, expected_verified_epoch=self.epoch, allow_prior_expiring=True)
        time.sleep(1.2)
        latest = max(int(Path(k).stem) for k in bucket.inventory_snapshot() if '/manifest/' in k)
        self.open()
        equal(self.startup[1], latest)
        require(self.startup[1] >= refs['head']['id']
                and self.remaining >= refs['verified_remaining'], 'unexplained version loss at reopen')
        selected = {v['sst']['id'] for run in refs['head']['compacted'] for v in run['sst_views']}
        if self.startup[1] == refs['head']['id'] or not set(self.compacted) - selected:
            equal(self.remaining, refs['verified_remaining'])
        self.record('resumed', elapsed_ns=now() - self.service_start, remaining=self.remaining)
        return refs, current

    def crossing(self):
        refs, current = self.service('window')
        removed = {Path(k).stem for e in self.run.bucket.mutation_events[self.offset:]
                   if e['method'] in ('MULTI_DELETE', 'DELETE') and confirmed(e)
                   for k in e['keys'] if '/compacted/' in k and e['before'][k]
                   and e['after'][k] is None and k not in current}
        retired = self.l0 & removed
        self.record('crossing', retired=sorted(retired), sequence=self.state['sequence'])
        selected = {v['sst']['id'] for run in refs['head']['compacted'] for v in run['sst_views']}
        require(retired and selected - self.window_compacted, 'no retiring compaction in window')
        self.window_compacted = selected
        self.window += 1
        self.debits = 0
        self.offset = len(self.run.bucket.mutation_events)
        self.l0.clear()

    def fixture_headroom(self):
        bucket = self.run.bucket
        stats = bucket.stats()
        requests = stats['request_budget']
        require(not bucket.mutation_truncated and not requests['refused'], 'fixture trace')
        limits = bucket.request_budget
        # Preserve the priced final episode, including a second collection after reopening.
        product, control, events, charge = ((8192, 64, 4096, 4 << 20) if self.trace.long
                                            else (512, 12, 256, 512 << 10))
        # Leave room for two ordinary grants before the tighter Silo fixture stop.
        if (stats['live_count'] > 512 or stats['live_bytes'] > 32 << 20
                or requests['product'] > limits.product_limit - product
                or requests['control'] - requests['cleanup'] > limits.control_limit - limits.cleanup_reserve - control
                or len(bucket.mutation_events) > bucket.mutation_limit - events
                or bucket.mutation_bytes > bucket.mutation_byte_limit - charge
                or self.trace.used > self.trace.limit - 2 * self.trace.reserve or self.offers >= 30_000
                or time.monotonic() + 60 >= self.run.deadline):
            self.record('limits', stats=stats, bytes=self.trace.used)
            raise Cutoff('fixture headroom')

    def guard(self, build=False, drop=False):
        self.fixture_headroom()
        if self.offers % 128 == 0:
            self.record('disk', postgres=self.run.check_postgres_disk())
            if self.trace.long:
                self.fixture_headroom()
        # A Build needs both B sets, four possible tails, and inline cancellation.
        projected = 2 * self.n + 781 + int(drop) if build else 129
        if self.args.uninterrupted:
            if build and not self.build_admission:
                raise Cutoff('Build version admission refused')
            if not build and self.admission != 'available':
                raise Cutoff('data admission refused: ' + self.admission)
            if self.ids['wal'] < 1:
                raise Cutoff('uninterrupted WAL projection')
            return
        if (self.remaining <= 1024 or self.remaining < projected or self.admission != 'available'
                or (build and not self.build_admission)
                or self.ids['wal'] < 8 or self.ids['sequence'] < 135):
            self.service('projection', build=build, drop=drop)
            if (self.remaining < projected or self.admission != 'available'
                    or (build and not self.build_admission)
                    or self.ids['wal'] < 8 or self.ids['sequence'] < 135):
                raise Cutoff('no capacity after one legal continuation')
        sample = self.run.bucket.stats()
        trigger = dict(live=[sample['live_count'], sample['live_bytes']],
                       confirmed=self.storage['confirmed'], dispatched=self.sample_storage()['dispatched'])
        count, size = self.exposure(**trigger)
        if count >= 384 or size >= 80 << 20:
            self.settle('pressure', trigger=trigger)
        elif build and (count > 60 or size >= 28 << 20):
            self.settle('before-build', trigger=trigger)
        # Service and the final pressure observation can spend the entry balance.
        if self.trace.long:
            self.fixture_headroom()

    def update(self, change=None, *, regions=None):
        prior = self.state
        if regions is None:
            key, fields = change or ordinary(prior['sequence'] + 1)
            dml = f'UPDATE orders SET {fields} WHERE order_id={key};'
            keys = [('O', key)]
        else:
            key, fields = 'regions', regions
            dml = ''.join(f"UPDATE customers SET region='{region}' WHERE customer_id={cid};"
                          for cid, region in regions)
            keys = [('C', cid) for cid, _ in regions]
        start = now()
        self.offers += 1
        self.record('offer', sequence=prior['sequence'] + 1, key=key, fields=fields,
                    due_ns=self.due, started_ns=start)
        self.state = self.run.change(prior, dml, keys, writer=self.writer)
        captured = now()
        xid = self.state['lineage']['receipt'][1]
        require(type(xid) is int and xid > 0, 'missing change identity')
        commit = int(self.run.sql(
            f"SELECT (extract(epoch from pg_xact_commit_timestamp('{xid}'::xid))*1000000000)::numeric(30,0)"))
        self.run.feedback(self.state['cut'])
        feedback = now()
        if regions is None:
            debit = self.observe('data', prior=prior)
        else:
            delta = sales(prior).keys() ^ sales(self.state).keys()
            debit = 1 + len(keys) + len({r[0] for r in delta})
            self.observe('data', debit=debit)
        read = now()
        if self.client:
            self.client.unit(self.ask, self.state)
            self.client.ack(self.ask)
            self.observe('ack', debit=1)
            self.check_delivery()
        self.debits += debit
        done = now()
        self.record('verified', cut=self.state['cut'], sequence=self.state['sequence'], debit=debit,
                    done_ns=done,
                    source_commit_unix_ns=commit, verified_unix_ns=time.time_ns(),
                    elapsed_ns=done - start, capture_ns=captured - start, feedback_ns=feedback - start,
                    read_ns=read - start, remaining=self.remaining,
                    continuation_ns=None if self.service_start is None else done - self.service_start)
        self.service_start = None

    def exercise(self):
        self.open()
        self.rotate()
        prefix = self.args.prefix
        if self.control and not prefix:
            return controls.exercise(self, self.control)
        schedule = now()
        phase = 0
        while self.window <= 3:
            if prefix and self.offers == prefix:
                if not self.args.uninterrupted:
                    self.settle('prefix')
                return 'prefix'
            if prefix and self.offers == prefix // 2 and not self.args.uninterrupted:
                self.service('prefix')
            if self.args.arm == 'lifecycle' and phase < 3 and (
                    self.offers >= prefix * phase // 3 if prefix else self.debits >= OFFSETS[phase]):
                self.rotate(15)
                self.guard(build=True, drop=phase == 2)
                self.lifecycle(phase)
                phase += 1
            if self.control == 'contention':
                self.due = schedule + self.offers * SECOND
                time.sleep(max(0, self.due - now()) / SECOND)
            self.rotate()
            self.guard()
            self.update()
            if self.debits >= 8192:
                require(self.args.arm != 'lifecycle' or phase == 3, 'missing lifecycle')
                if self.args.uninterrupted:
                    raise Cutoff('uninterrupted crossing without settlement')
                self.crossing()
                phase = 0

        # Cold continuation. Move both orders away one at a time to expose Q4's
        # hidden witness count, then restore both. No continuation earns a debit
        # in an earlier window.
        away = [(101, 'customer_id=2'), (102, 'customer_id=2'),
                (101, 'customer_id=1'), (102, 'customer_id=1')]
        if self.state['sequence'] % 32 == 0:
            away.insert(0, (101, 'customer_id=1, amount=2'))
        for i in range(33):
            self.rotate()
            self.guard()
            self.update(away[i] if i < len(away) else None)
        self.settle('continuation')
        return 'three windows'


class Trace:
    def __init__(self, stream, *, long=False):
        self.stream = stream
        self.long = long
        self.limit = 2 * TRACE_BYTES if long else TRACE_BYTES
        self.reserve = (320 if long else 80) << 20
        self.used = 0
        self.digest = hashlib.sha256()

    def write(self, text):
        data = text.encode()
        # Keep space for the fixture's single bounded pending-mutations dump and
        # final reconciliation/key-directory records even if an earlier write fails.
        pending = text.startswith('{"event": "ms140_pending_mutations"')
        emergency = text.startswith(('{"event": "failure"', '{"event": "key_custody"',
                                     '{"event": "reconciliation_required"')) or text == '\n'
        reserve = 0 if emergency else (1 << 20) if pending else self.reserve
        require(self.used + len(data) <= self.limit - reserve, 'trace bound')
        self.used += len(data)
        self.digest.update(data)
        return self.stream.write(text)

    def flush(self):
        self.stream.flush()


def exercise(run, args, trace):
    run.ms147 = True
    run.ms140_sql = Q4_SQL
    if args.control == 'retirement':
        run.ms140_target = 'view'
    run.sql(seed_unmatched_customers_sql(990 if args.control == 'orders' else args.size - 5))
    if args.control == 'orders':
        run.sql(controls.order_seed())
    run.sql('UPDATE orders SET amount=2 WHERE order_id=101;')
    proof.record('ms148_start', size=args.size, arm=args.arm, prefix=args.prefix,
                 uninterrupted=args.uninterrupted, interrupt=args.interrupt,
                 daemon=args.expected_daemon, control=args.control, query=Q4_SQL,
                 namespace=proof.native_namespace(run), bucket=run.bucket.name)
    with (tempfile.TemporaryDirectory(dir='/private/tmp') as directory,
          connection(run.root) as oracle, connection(run.root) as writer):
        prior = run._sql
        history = History(run, args, directory, writer, trace)
        run._sql = oracle
        try:
            with history.worker:
                if args.interrupt:
                    from native_ms148_interrupt import exercise as interrupt
                    interrupt(history, args.interrupt)
                    return 'interrupt'
                try:
                    outcome = history.exercise()
                except Cutoff as stop:
                    history.record('cutoff', reason=str(stop), remaining=history.remaining,
                                   data_admission=history.admission, build_admission=history.build_admission,
                                   next_input=ordinary(history.state['sequence'] + 1))
                    outcome = 'incomplete'
                history.check_delivery()
                history.record('final', outcome=outcome, remaining=history.remaining)
            run.drop(history.state['cut'])
            return outcome
        finally:
            run._sql = prior
            if history.client:
                history.client.close()


def fixture_profile(args):
    if args.interrupt:
        return 'ms148-extended' if args.interrupt == 'absolute' else None
    if args.control:
        return 'ms148-extended' if args.control in ('manual', 'contention') else None
    if not args.prefix:
        return 'ms148'
    if (args.arm == 'lifecycle' and not args.uninterrupted
            and (args.prefix == 96 or args.size == 1024)):
        return 'ms148-extended'
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    args = controls.registration(parser, argv, launch=True)
    if args.interrupt:
        from native_ms148_interrupt import CASES, DELIVERY
        if (args.uninterrupted or args.prefix or args.size == 256 or args.interrupt not in CASES
                or args.arm != ('delivery' if args.interrupt in DELIVERY else 'ordinary')):
            parser.error('interruptions require their own registered history')
    output = validate_output_path(args.output)
    profile = fixture_profile(args)
    long = profile == 'ms148'
    require(shutil.disk_usage(output.parent).free >= (4 if long else 2) * TRACE_BYTES, 'trace disk headroom')

    def on_interrupt(_signum, _frame):
        raise InterruptedError('campaign interrupted')

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, on_interrupt)
    signal.signal(signal.SIGALRM, base.timeout)
    fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream, redirect_stdout(trace := Trace(stream, long=long)):
        check_exclusion(expected_daemon=args.expected_daemon)
        with fixture(args.revision, args.tree_sha256, args.binary, args.binary_sha256, 5, 'ms140',
                     expected_daemon=args.expected_daemon,
                     profile=profile) as resources:
            run, _, _ = resources
            outcome = exercise(run, args, trace)
            equal(proof.source_pin(proof.ROOT), (args.revision, args.tree_sha256))
            equal(hashlib.sha256(args.binary.read_bytes()).hexdigest(), args.binary_sha256)
            run.check_budget()
        stats = run.bucket.stats()
        if long:
            require(stats['upstream_sends']['reused'] > 0, 'no upstream reuse')
        require(not run.bucket.mutation_truncated and not stats['request_budget']['refused'],
                'incomplete history trace')
        if not args.interrupt:
            require(not stats['transport_failure_total'] and not stats['failed_deletes']
                    and not stats['containment_stops'], 'storage failure')
        check_exclusion(expected_daemon=args.expected_daemon)
        proof.record('ms148_complete', outcome=outcome, stats=stats, mutations=len(run.bucket.mutation_events),
                     mutation_bytes=run.bucket.mutation_bytes, prior_digest=trace.digest.hexdigest())
    print(outcome, trace.digest.hexdigest(), output)
    return 2 if outcome == 'incomplete' else 0


if __name__ == '__main__':
    raise SystemExit(main())

"""Offline MS-148 driver, bounds and independently recomputed trace regressions."""
import hashlib
import io
import json
import tempfile
import unittest
from contextlib import contextmanager, nullcontext, redirect_stdout
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import native_ms148_reduce as reducer
import native_ms148_sustain as live
from native_lifecycle_fixture import DEFAULT_DAEMON
from native_silo import Bucket


def model(seq):
    """Two active regions with the period-32 move, values in PostgreSQL cents."""
    key = 2 if seq % 32 == 0 else 1
    amount = 200 if seq % 2 else 300
    customers = [{'C': [1, 'North']}, {'C': [2, 'South']}]
    customers.extend({'C': [i, f'West-CH-Region-Unmatched-{i:07d}']} for i in range(9, 36))
    orders = [[101, key, amount], [102, 1, 2000], [103, 2, 700]]
    images = customers + [{'O': row} for row in orders]
    sales = [['North', 1 + (key == 1), str(2000 + amount * (key == 1))],
             ['South', 1 + (key == 2), str(700 + amount * (key == 2))]]
    counts = [[r, n] for r, n, _ in sales]
    sums = [[r, a] for r, _, a in sales]
    cut = 100 + seq * 50
    prior = [101, 2 if (seq - 1) % 32 == 0 else 1, 500 - amount]
    receipt = [cut, 0, []] if seq == 1 else [
        cut, seq, [{'old': {'O': prior}, 'new': {'O': orders[0]}}]]
    return dict(sequence=seq, cut=cut, source='source:wfslot:150',
                lineage=dict(sequence=seq, cut=cut, source='source:wfslot:150', floor=cut,
                             receipt=receipt, images=images),
                orders=dict(rows=[[i, n, n] for i, _, n in orders]), sales=dict(rows=sales),
                r2=dict(rows=counts), r3=dict(rows=sums), r4=dict(rows=counts), r5=dict(rows=sums))


def app(run, command):
    _, _, _, generation, request, op, *_ = command.split()
    if int(generation) != run.client:
        return {'error': 'invalid identity'}
    if op == 'status':
        return dict(status='Tail', generation=run.client, request=run.request, last=run.acked)
    if op == 'pull':
        if run.acked == run.seq:
            return {'status': 'current'}
        rows = [] if not run.acked else [r + [-1] for r in model(run.acked)['sales']['rows']]
        rows += [r + [1] for r in run.state['sales']['rows']]
        edits = {tuple(r[:3]): 0 for r in rows}
        for row in rows:
            edits[tuple(row[:3])] += row[3]
        delta = [list(r) + [n] for r, n in sorted(edits.items()) if n]
        index = run.ordinal
        run.ordinal += 1
        return dict(kind=('begin', 'rows', 'end')[index], ordinal=index, binding='fixture',
                    token='ABe'[index] + f'{run.seq:064x}', last=index == 1,
                    member='sales' if index == 1 else None, rows=delta if index == 1 else [],
                    sequence=run.seq, xid=run.state['lineage']['receipt'][1],
                    cut=run.state['cut'], snapshot=not run.acked)
    run.request = int(request)
    run.remaining -= 1
    if op == 'register':
        run.client += 1
        run.acked = run.ordinal = 0
        return dict(status='registered', generation=run.client, binding='fixture', token='start')
    if op == 'cancel':
        return dict(status='cancelled')
    if op != 'ack' or run.ordinal != 3:
        raise AssertionError(op)
    run.acked = run.seq
    run.ordinal = 0
    return dict(status='acked')


def expected(arm='ordinary', control=None):
    return SimpleNamespace(revision='a' * 40, tree_sha256='b' * 64, binary_sha256='c' * 64,
                           size=32, arm=arm, expected_daemon=DEFAULT_DAEMON, control=control,
                           prefix={'timeout': None, 'contention': 96}.get(control, 12),
                           uninterrupted=control == 'contention')


def simulated_trace(arm='ordinary', directory=None, control=None):
    """Twelve source offers through the actual driver, no live fixture."""
    stats = dict(operations={}, live_count=0, live_bytes=0, peak_count=1, peak_bytes=8,
                 request_budget=dict(total=1, product=0, control=1, cleanup=1, refused=0,
                                     product_stopped=False, control_stopped=False),
                 failed_deletes=0, containment_stops=0, transport_failure_total=0, operations_inflight=0)
    run = SimpleNamespace(ms147=True, case='ms140', deadline=float('inf'), sql=lambda _: 1,
                          last_drain_reconciled=True,
                          check_postgres_disk=lambda: {}, epoch=0, remaining=0, client=0,
                          ms140_credentials=['fixture'], pending=None, view=None)
    bucket = SimpleNamespace(name='b', stats=lambda: stats, mutation_truncated=False,
                             mutation_events=[], mutation_bytes=0, mutation_limit=8192,
                             active=lambda: 0, pending_puts={}, unresolved_puts=set(),
                             mutation_byte_limit=4 << 20)
    bucket.request_budget = SimpleNamespace(product_limit=8072, control_limit=120, cleanup_reserve=32,
                                            stats=lambda: dict(product=run.puts + run.deletes))
    run.bucket = bucket
    record = live.proof.record
    args = SimpleNamespace(arm=arm, size=32, prefix=expected(arm, control).prefix,
                           uninterrupted=control == 'contention', control=control)
    trace = live.Trace(io.StringIO())

    inventory, mutations = {}, []
    run.price = run.wal = run.puts = run.deletes = 0
    prefix = 'ms147-v1/b/'

    def change(key, size):
        prior = inventory.get(key)
        if size is None:
            del inventory[key]
            run.deletes += 1
        else:
            inventory[key] = size
            run.puts += 1
        event = dict(method='DELETE' if size is None else 'PUT', keys=[key], request_bytes=size or 0,
                     status=204 if size is None else 200, outcome='response', delivery='delivered',
                     started_ns=live.now(), ended_ns=live.now(), before={key: prior}, after={key: size})
        mutations.append(event)
        bucket.mutation_events.append(event)
        stats['live_count'], stats['live_bytes'] = len(inventory), sum(inventory.values())
        stats['peak_count'] = max(stats['peak_count'], stats['live_count'])
        stats['peak_bytes'] = max(stats['peak_bytes'], stats['live_bytes'])
        run.price += 768 + 3 * len(key)
        bucket.mutation_bytes = run.price

    def wal():
        run.wal += 1
        key = prefix + f'wal/{run.wal:020}.sst'
        change(key, 100)
        if run.wal % 128 == 0:
            for stale in list(inventory):
                if '/wal/' in stale and stale != key:
                    change(stale, None)

    def capture(seq):
        if seq > 1:
            wal()
        if control == 'manual' and seq == 4:
            run.advance = 31 * live.SECOND
        run.seq = seq
        run.state = model(seq)
        run.remaining -= 39 if seq == 1 else 4
        record('oracle', expected=run.state)
        return run.state

    def ask(cmd=None):
        if cmd is None:
            return {'ready': 100 + max(1, run.seq) * 50}
        if cmd == 'lineage':
            return run.state['lineage']
        if cmd == 'maintain':
            if run.l0:
                output = f'{run.epoch + 1000:026d}'
                change(prefix + f'compacted/{output}.sst', 100)
                refs['head']['compacted'] = [dict(id=0, sst_views=[dict(sst=dict(id=output))])]
            refs['head']['replay_after_wal_id'] = run.wal
            refs['inventory']['last_wal_id'] = refs['highwaters']['wal_id'] = run.wal
            protected = live.proof.reference_keys(run, refs) | live.active_metadata(run, refs)
            for stale in sorted(inventory.keys() - protected):
                change(stale, None)
            run.l0 = []
        if cmd in ('maintain', 'collect'):
            return dict(cut=run.state['cut'], wal=1, replay_after=run.wal,
                        objects=len(inventory), bytes=sum(inventory.values()))
        if cmd == 'references':
            return deepcopy(refs)
        if cmd == 'grant 0 1 1':
            wal()
            run.remaining -= 1
            return dict(status='granted', revision=1)
        if cmd.startswith('app '):
            if cmd.split()[5] in ('register', 'ack', 'cancel'):
                wal()
            return app(run, cmd)
        if cmd == 'status' or cmd.startswith('verify '):
            return dict(status='verified', operation=run.pending, copied=32, retained=0)
        if cmd.startswith(('build ', 'cancel ', 'activate ', 'drop ')):
            op, num, *_ = cmd.split()
            if op == 'activate' and not run.pending:
                return dict(status='rejected')
            wal()
            run.remaining -= 1 if op == 'drop' else 33
            run.pending = int(num) if op == 'build' else None
            if op == 'activate':
                run.view = int(num)
            elif op == 'drop':
                run.view = None
            return dict(status=dict(build='pending', activate='active', cancel='cancelled',
                                    drop='dropped')[op], operation=int(num), reason='operator')
        if cmd != 'ledger':
            raise AssertionError(cmd)
        value = dict(run.state)
        receipt = value.pop('lineage')['receipt']
        view = dict(query=4, generation=run.view, plan='indexed', types=['text'], scale=2,
                    sequence=run.seq, cut=run.state['cut'], rows=[[['North'], 1], [['South'], 1]])
        ids = dict(wal=1500, sequence=20000, manifest=50, compactions=50, writer_epoch=1,
                   compactor_epoch=1, sorted_run=10)
        used = run.puts - run.baseline
        budget = dict(terminal_wal=run.pending, spendable=ids, remaining=ids, successor=None,
                      dispatched=[used, used*100], confirmed=[used, used*100], attempts=used,
                      successor_puts=used, work=[10, 10, 10], control=[1, 1, 1],
                      pending_denial=None, ready_tail=0)
        return dict(value, data_admission='available', build_admission=True, queued=0,
                    polls=dict(due=0, pending=0, grace=0),
                    work=dict(activation_charged=400_000_000, charged=0, last_sales=1, last_filtered=None),
                    peak_queued=0, source_restart_lag=0, view=view if run.view else {'error': 'absent'},
                    ledger=dict(epoch=run.epoch, remaining=run.remaining,
                                startup_remaining=run.startup, startup_manifest=2 * (run.epoch - 1),
                                startup_compacted=run.selected, l0=run.l0, budget=budget,
                                data=dict(rows=32, bytes=1200, receipt=receipt, wal_rows=4, batch_rows=6)))

    def close():
        stats['operations'] = dict(PUT=dict(requests=run.puts), DELETE=dict(requests=run.deletes))
        stats['requests'] = sum(v['requests'] for v in stats['operations'].values())
        stats['request_budget'].update(product=stats['requests'], total=stats['requests'] + 1)
        record('ms140_store_close', truncated=False, inventory=inventory, mutations=mutations, stats=stats)
        mutations.clear()

    @contextmanager
    def process(mode, **_options):
        run.selected = [v['sst']['id'] for r in refs['head']['compacted'] for v in r['sst_views']]
        run.baseline = run.puts
        run.epoch += 1
        revision = 2 * run.epoch - 1
        refs['head'].update(id=revision, writer_epoch=run.epoch)
        refs['inventory']['manifest_revision'] = revision
        refs['highwaters'].update(manifest_revision=revision, writer_epoch=run.epoch)
        record('start', worker=run.epoch, mode=mode, fault=_options.get('fault'))
        wal()
        for key in sorted((live.proof.reference_keys(run, refs) | live.active_metadata(run, refs))
                          - inventory.keys()):
            if '/wal/' not in key:
                change(key, 100)
        run.l0 = [f'{run.epoch:026d}']
        change(prefix + f'compacted/{run.l0[0]}.sst', 100)
        run.startup = run.remaining = 8192 if mode == 'init' else 8140
        yield ask, None
        # A metadata-only revision during close cannot justify version credit.
        change(prefix + f'manifest/{revision+1:020}.manifest', 100)
        record('child_high_water', cumulative_peak_rss_bytes=100, cumulative_child_cpu_seconds=1.0)
        close()

    def snapshot():
        record('slot_initial', slot='wfslot', confirmed=150, active=True, positions=[150]*3)
        return capture(1)

    run.seq = 0
    run.snapshot = snapshot
    run.process = process
    run.change = lambda *_a, **_kw: capture(run.seq + 1)
    run.slot_status = lambda: dict(active=False, confirmed=run.state['cut'])
    run.feedback = lambda cut: record('feedback', slot='wfslot', cut=cut, confirmed=cut, active=True,
                                      lag=1, positions=[cut] * 3)
    refs = dict(head=dict(id=1, l0=[], compacted=[], segments=[], external_dbs=[], checkpoints=[],
                          writer_epoch=1, compactor_epoch=1, last_l0_seq=1, replay_after_wal_id=1),
                protected=[], inventory=dict(manifest_revision=1, compactions_revision=1,
                                              last_wal_id=1, verified_suffix_files=0),
                gc=dict(compactions_compactor_epoch=1, compactions_revision=1, compactions=[]),
                highwaters=dict(manifest_revision=1, compactions_revision=1, writer_epoch=1,
                                compactor_epoch=1, sequence_row=1, wal_id=1, sorted_run_id=0),
                recovery=dict(continuation='Normal', ready_tail=0), verified_remaining=8150 if control == 'timeout' else 8140)
    bucket.inventory = bucket.inventory_snapshot = inventory.copy
    history = live.History(run, args, directory, None, trace)
    # Advance every observation together for the synthetic lease rotation.
    run.advance = 0
    monotonic = live.now

    def clock():
        return monotonic() + run.advance

    with redirect_stdout(trace), patch.object(live.time, 'sleep'), patch.object(
            live, 'now', clock), patch.object(live.time, 'monotonic_ns', clock), patch.object(
            live, 'snapshot', return_value={('North',): 1, ('South',): 1}):
        record('fixture_start', fixture_id='fixture', revision='a' * 40, binary_sha256='c' * 64,
               image=live.proof.SILO_IMAGE, case='ms140', count=5,
               daemon_id=DEFAULT_DAEMON.split()[0], network_name='net')
        record('ms140_clock', origin_ms=1_797_852_235_296, uncertainty_ms=100)
        record('ms140_store_open', inventory={})
        record('ms140_commit_clock', enabled=True)
        extended = control in ('manual', 'contention')
        record('fixture_pin', source_revision='a' * 40, source_tree_sha256='b' * 64,
               binary_sha256='c' * 64, postgresql_version='180007', case='ms140',
               silo=dict(container_id='container', fixture_id='fixture', image_reference=live.proof.SILO_IMAGE,
                         network_name='net', network_id='network', network_peers=['container']),
               postgresql_settings_sha256=reducer.PG_SETTINGS, silo_image=live.proof.SILO_IMAGE,
               starting_inventory={}, max_requests=16504 if extended else 8192,
               max_workers=20, max_seconds=300 if extended else 180, bucket='b')
        record('ms148_start', **vars(args), query=live.Q4_SQL, namespace='ms147-v1',
               bucket='b', interrupt=None, daemon=DEFAULT_DAEMON)
        with history.worker:
            outcome = history.exercise()
            history.check_delivery()
            if history.client:
                history.client.close()
            history.record('final', outcome=outcome, remaining=history.remaining)
        record('dropped', slot='wfslot', cut=history.state['cut'])
        close()
        record('silo_teardown', container_id='container', removed=True)
        record('silo_stop', container_id='container', returncode=0)
        record('silo_network_teardown', network_id='network', removed=True)
        record('cleanup_verified', fixture_id='fixture')
        record('ms148_complete', stats=stats, outcome=outcome, mutations=run.puts + run.deletes,
               mutation_bytes=run.price,
               prior_digest=trace.digest.hexdigest())
    return trace.stream.getvalue().encode(), trace.digest.hexdigest()


class TestSustain(unittest.TestCase):
    def test_fixture_profile(self):
        for size in (32, 1024):
            args = SimpleNamespace(arm='lifecycle', size=size, prefix=None,
                                   uninterrupted=False, control=None, interrupt=None)
            self.assertEqual(live.fixture_profile(args), 'ms148')
            args.prefix = 32
            self.assertEqual(live.fixture_profile(args), 'ms148-extended' if size == 1024 else None)
            args.prefix = 96
            self.assertEqual(live.fixture_profile(args), 'ms148-extended')
            args.uninterrupted = True
            self.assertIsNone(live.fixture_profile(args))
            args.arm = 'ordinary'
            args.uninterrupted = False
            self.assertIsNone(live.fixture_profile(args))
            args.arm, args.prefix, args.control = 'lifecycle', 12, 'manual'
            self.assertEqual(live.fixture_profile(args), 'ms148-extended')
            args.arm, args.prefix, args.control = 'delivery', 96, 'contention'
            self.assertEqual(live.fixture_profile(args), 'ms148-extended')
            args.prefix, args.control, args.interrupt = None, None, 'absolute'
            self.assertEqual(live.fixture_profile(args), 'ms148-extended')
            args.interrupt = 'lag3'
            self.assertIsNone(live.fixture_profile(args))

    def test_default_and_explicit_budget(self):
        with patch.object(Bucket, 'control_request', return_value=(200,)), patch.object(Bucket, 'start'):
            old, new = Bucket(1), Bucket(1, profile='ms148')
            extended = Bucket(1, profile='ms148-extended')
            for name in ('ms148', 'ms148-extended'):
                with self.assertRaises(ValueError):
                    Bucket(1, profile=name, predecessor=old)
                with self.assertRaises(ValueError):
                    Bucket(1, profile=name, request_limit=9000)
            with self.assertRaises(ValueError):
                Bucket(1, profile='unknown')
        self.assertEqual([(b.max_seconds, b.max_workers) for b in (old, extended, new)],
                         [(180, 20), (300, 20), (5400, 64)])
        for bucket, limits in ((old, (8072, 120, 32, 8192, 4 << 20)),
                               (extended, (16384, 120, 32, 8192, 4 << 20)),
                               (new, (1048576, 2048, 256, 262144, 256 << 20))):
            meter = bucket.request_budget
            self.assertEqual((meter.product_limit, meter.control_limit, meter.cleanup_reserve,
                              bucket.mutation_limit, bucket.mutation_byte_limit), limits)
            meter.product = meter.product_limit - 1
            meter.total = meter.product
            self.assertTrue(meter.product_request())
            self.assertFalse(meter.product_request())
            for _ in range(meter.control_limit - meter.cleanup_reserve):
                self.assertTrue(meter.control_request())
            self.assertFalse(meter.control_request())
            for _ in range(meter.cleanup_reserve):
                self.assertTrue(meter.control_request(True))
            self.assertFalse(meter.control_request(True))

    def test_unique_keys_and_moves(self):
        for seq in (2, 3, 31, 32, 33, 34):
            self.assertEqual(live.data_rows(model(seq - 1), model(seq)),
                             (5, 8) if seq in (32, 33) else (4, 6))
        with self.assertRaises(AssertionError):
            live.data_rows(model(2), model(2))

    def test_scenario_framing(self):
        bucket = SimpleNamespace(stats=lambda: dict(peak_count=0, peak_bytes=0))
        store = SimpleNamespace(bucket=lambda **_: nullcontext(bucket))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'trace'
            for label in ('ms140', 'ms148', 'ms148-extended', 'ms148-extended-extra'):
                output = io.StringIO()
                with (redirect_stdout(output),
                      patch.object(live.base, 'tempfile', SimpleNamespace(
                          TemporaryDirectory=lambda **_: nullcontext(directory))),
                      patch.object(live.base, 'postgres', return_value=nullcontext((None, None)))):
                    with live.base.scenario(None, store, label):
                        pass
                prefix = output.getvalue().encode()
                end = dict(event='ms148_complete', ns=1, prior_digest=hashlib.sha256(prefix).hexdigest())
                wire = prefix + json.dumps(end).encode() + b'\n'
                path.write_bytes(wire)
                rows = reducer.records(path, hashlib.sha256(wire).hexdigest())
                if label.endswith('-extra'):
                    with self.assertRaises(AssertionError):
                        list(rows)
                else:
                    self.assertEqual(list(rows), [end])

    def test_manual_and_rotation(self):
        with tempfile.TemporaryDirectory() as directory:
            data, digest = simulated_trace('lifecycle', directory, 'manual')
            path = Path(directory) / 'trace'
            path.write_bytes(data)
            result = reducer.Replay(reducer.records(path, digest)).reduce(expected('lifecycle', 'manual'))
            self.assertEqual([result['control'], result['registrations']], ['manual', 2])
            self.assertTrue((path.parent / 'generation-2' / 'application.sqlite3').exists())

    def test_delivery_and_lifecycle(self):
        with tempfile.TemporaryDirectory() as directory:
            data, digest = simulated_trace('lifecycle', directory)
            path = Path(directory) / 'trace'
            path.write_bytes(data)
            result = reducer.Replay(reducer.records(path, digest)).reduce(expected('lifecycle'))
            self.assertEqual([result['outcome'], result['registrations']], ['prefix', 1])
            events = [json.loads(line) for line in data.splitlines()]
            for name in ('ms140_fault_applied', 'ms140_fault_control', 'ms148_tick', 'ms148_lifecycle'):
                pos = next(i for i, e in enumerate(events) if e['event'] == name)
                with self.subTest(name=name), self.assertRaises(AssertionError):
                    reducer.Replay(events[:pos] + events[pos+1:]).reduce(expected('lifecycle'))

    def reject_rehashed(self, events, pins):
        def encode(event):
            return json.dumps(event).encode() + b'\n'

        body = b''.join(map(encode, events[:-1]))
        body += encode(dict(events[-1], prior_digest=hashlib.sha256(body).hexdigest()))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'trace'
            path.write_bytes(body)
            digest = hashlib.sha256(body).hexdigest()
            list(reducer.records(path, digest))
            with self.assertRaises(AssertionError):
                reducer.Replay(reducer.records(path, digest)).reduce(pins)

    def test_foreign_identity_and_controls(self):
        data, _ = simulated_trace()

        def rows():
            return list(map(json.loads, data.splitlines()))

        for key in ('fixture_product', 'fixture_bytes'):
            events = rows()
            offer, verified = [e for e in events if e['event'] in ('ms148_offer', 'ms148_verified')][:2]
            verified[key] = offer[key]
            self.reject_rehashed(events, expected())

        for name, index, key, value in (
                ('ms148_verified', 3, 'fixture_product', 0), ('ms148_offer', 11, 'fixture_bytes', 1 << 30),
                ('slot_initial', 0, 'slot', 'foreign'), ('feedback', 1, 'slot', 'foreign'),
                ('dropped', 0, 'slot', 'foreign'), ('start', 0, 'fault', 'manual'),
                ('start', 1, 'worker', 3), ('start', 1, 'mode', 'init'),
                ('silo_teardown', 0, 'removed', False), ('silo_network_teardown', 0, 'network_id', 'other'),
                ('ms148_excluded', 0, 'epoch', 0), ('ms148_verified', 6, 'continuation_ns', None)):
            with self.subTest(event=name, field=key):
                events = rows()
                [e for e in events if e['event'] == name][index][key] = value
                self.reject_rehashed(events, expected())
        for key, value in (('expected_daemon', 'other Docker Desktop 29.10.1'),
                           ('revision', 'd' * 40), ('tree_sha256', 'd' * 64), ('binary_sha256', 'd' * 64),
                           ('arm', 'delivery'), ('size', 1024), ('prefix', 32), ('uninterrupted', True)):
            with self.subTest(pin=key):
                pins = expected()
                setattr(pins, key, value)
                self.reject_rehashed(rows(), pins)
        events = rows()
        for event in events:
            if event.get('reason') == 'prefix' and event['offers'] == 6:
                event['reason'] = 'projection'
        self.reject_rehashed(events, expected())
        events = rows()
        begin = next(i for i, e in enumerate(events) if e['event'] == 'ms148_flush' and e['offers'] == 12)
        end = next(i for i, e in enumerate(events) if e['event'] == 'ms148_final')
        self.reject_rehashed(events[:begin] + events[end:], expected())
        events = rows()
        close = next(e for e in events if e['event'] == 'ms140_store_close')
        close['stats']['request_budget'].update(product=0, total=1)
        self.reject_rehashed(events, expected())

    def test_continuous_lease_clock(self):
        with tempfile.TemporaryDirectory() as directory:
            data, _ = simulated_trace('lifecycle', directory)
        rows = list(map(json.loads, data.splitlines()))
        self.reject_rehashed([e for e in rows if e['event'] != 'ms140_clock'], expected('lifecycle'))
        self.reject_rehashed(rows[:2] + rows[1:], expected('lifecycle'))
        for key, value in (('origin_ms', 0), ('origin_ms', True), ('uncertainty_ms', 101)):
            with self.subTest(field=key):
                events = deepcopy(rows)
                next(e for e in events if e['event'] == 'ms140_clock')[key] = value
                self.reject_rehashed(events, expected('lifecycle'))
        # Even consistent ages cannot put registration after its own WAL.
        events = deepcopy(rows)
        first = next(e for e in events if e['event'] == 'ms148_registered')
        close = next(e for e in events if e['event'] == 'ms140_store_close')
        registration = [m for m in close['mutations']
                        if m['method'] == 'PUT' and '/wal/' in m['keys'][0]][2]
        delay = registration['ended_ns'] + 1 - first['started_ns']
        first['started_ns'] += delay
        for row in events:
            if row['event'] == 'ms148_current':
                row['age_ns'] -= delay
        self.reject_rehashed(events, expected('lifecycle'))
        for kind in ('start', 'snapshot', 'restart', 'future'):
            with self.subTest(kind=kind):
                events = deepcopy(rows)
                if kind == 'start':
                    next(e for e in events if e['event'] == 'ms148_registered')['started_ns'] = 0
                else:
                    if kind == 'snapshot':
                        current = next(e for e in events if e['event'] == 'ms148_current')
                    else:
                        resume = next(i for i, e in enumerate(events) if e.get('kind') == 'resume')
                        current = next(e for e in events[resume:] if e['event'] == 'ms148_current')
                    current['age_ns'] = current['age_ns'] + live.SECOND if kind == 'future' else 0
                self.reject_rehashed(events, expected('lifecycle'))

    def test_late_wal(self):
        with tempfile.TemporaryDirectory() as directory:
            data, _ = simulated_trace('lifecycle', directory)
        for index, response, ordinal in (
                (0, 'feedback', 0), (1, 'ms148_written', 0), (2, 'ms140_fault_control', 0),
                (3, 'ms140_fault_control', 1), (4, 'ms148_lifecycle', 0),
                (5, 'ms148_lifecycle', 1), (6, 'feedback', 1), (7, 'ms140_fault_control', 2)):
            with self.subTest(index=index):
                events = list(map(json.loads, data.splitlines()))
                close = next(e for e in events if e['event'] == 'ms140_store_close')
                wal = [m for m in close['mutations'] if m['method'] == 'PUT' and '/wal/' in m['keys'][0]]
                reply = [e for e in events if e['event'] == response][ordinal]['ns']
                self.assertLessEqual(wal[index]['ended_ns'], reply)
                wal[index].update(started_ns=reply+1, ended_ns=reply+2)
                self.reject_rehashed(events, expected('lifecycle'))

    def test_offer_clock_and_limits(self):
        data, _ = simulated_trace()
        rows = list(map(json.loads, data.splitlines()))
        offer = [e for e in rows if e['event'] == 'ms148_offer'][1]
        verified = [e for e in rows if e['event'] == 'ms148_verified'][1]
        offer['started_ns'] -= live.SECOND
        for field in ('elapsed_ns', 'capture_ns', 'feedback_ns', 'read_ns'):
            verified[field] += live.SECOND
        with self.subTest('overlap'):
            self.reject_rehashed(rows, expected())
        rows = list(map(json.loads, data.splitlines()))
        i = next(i for i, e in enumerate(rows) if e['event'] == 'ms148_disk')
        rows[i]['event'] = 'ms148_limits'
        with self.subTest('continued after limits'):
            self.reject_rehashed(rows, expected())

    def test_contention_and_headroom_stop(self):
        def short(h):
            h.open()
            h.rotate()
            h.due = live.now()
            h.guard()
            h.update()
            h.run.deadline = 0
            try:
                h.guard()
            except live.Cutoff as stop:
                h.record('cutoff', reason=str(stop), remaining=h.remaining,
                         data_admission=h.admission, build_admission=h.build_admission)
                return 'incomplete'
            raise AssertionError('missing fixture limit')

        with tempfile.TemporaryDirectory() as directory, patch.object(live.History, 'exercise', short):
            data, _ = simulated_trace('delivery', directory, 'contention')
        pins = expected('delivery', 'contention')
        rows = list(map(json.loads, data.splitlines()))
        self.assertEqual(reducer.Replay(rows).reduce(pins)['cutoff'], 'fixture headroom')
        for wrong in (dict(max_requests=8192), dict(max_seconds=180), dict(max_workers=64)):
            with patch.dict(next(e for e in rows if e['event'] == 'fixture_pin'), wrong):
                self.reject_rehashed(rows, pins)
        for case in ('before registration', 'after start', 'wrong cutoff', 'missing limit'):
            with self.subTest(case):
                events = deepcopy(rows)
                offer = next(e for e in events if e['event'] == 'ms148_offer')
                if case == 'before registration':
                    offer['due_ns'] = next(e for e in events if e['event'] == 'ms148_registered')['ns'] - 1
                elif case == 'after start':
                    offer['due_ns'] = offer['started_ns'] + 1
                elif case == 'wrong cutoff':
                    next(e for e in events if e['event'] == 'ms148_cutoff')['reason'] = 'service cap'
                else:
                    events = [e for e in events if e['event'] != 'ms148_limits']
                self.reject_rehashed(events, pins)

    def test_lifecycle_clock(self):
        with tempfile.TemporaryDirectory() as directory:
            data, _ = simulated_trace('lifecycle', directory)
        for case in ('negative', 'different origin', 'fraction', 'polls', 'excess polls'):
            with self.subTest(case):
                events = list(map(json.loads, data.splitlines()))
                commands = [e for e in events if e['event'] == 'ms148_lifecycle']
                if case == 'negative':
                    for command in commands:
                        command['elapsed_ns'] = -1
                elif case == 'different origin':
                    commands[1]['elapsed_ns'] += live.SECOND
                elif case == 'fraction':
                    commands[0]['elapsed_ns'] = float(commands[0]['elapsed_ns'])
                else:
                    next(e for e in events if e['event'] == 'ms148_tick')['polls'] = -1 if case == 'polls' else 201
                self.reject_rehashed(events, expected('lifecycle'))

    def test_early_settlement(self):
        data, _ = simulated_trace()
        rows = list(map(json.loads, data.splitlines()))
        self.assertEqual([r['attempt'] for r in rows if r['event'] == 'ms148_collection'], [0, 0])
        self.assertEqual(reducer.Replay(rows).reduce(expected())['outcome'], 'prefix')
        for case in ('probe', 'fixture_product', 'fixture_bytes', 'active', 'checkpoint',
                     'unused', 'floor', 'late'):
            with self.subTest(case=case):
                events = deepcopy(rows)
                i = next(i for i, e in enumerate(events) if e['event'] == 'ms148_collection')
                poll, settled = events[i:i + 2]
                refs = settled['refs']
                if case in ('probe', 'fixture_product', 'fixture_bytes'):
                    del poll[case]
                elif case == 'active':
                    refs['gc']['compactions'].append(dict(status='Running', destination=0))
                elif case == 'checkpoint':
                    refs['head']['checkpoints'].append(dict(id='checkpoint'))
                elif case == 'unused':
                    # This is a real object, but the manifest no longer selects it.
                    refs['head']['compacted'] = []
                    key = next(k for k in settled['protected'] if '/compacted/' in k)
                    settled['protected'].remove(key)
                    settled['unused'] = [key]
                elif case == 'floor':
                    poll['result']['replay_after'] -= 1
                else:
                    for e in events[i + 2:]:
                        e['ns'] += 13 * live.SECOND
                self.reject_rehashed(events, expected())

    def test_collection_fallback(self):
        with patch.object(live, 'early_candidate', return_value=False):
            data, _ = simulated_trace()
        rows = list(map(json.loads, data.splitlines()))
        polls = [e for e in rows if e['event'] == 'ms148_collection']
        self.assertEqual(len(polls), 12)
        for i, poll in enumerate(polls):
            for key in ('probe', 'fixture_product', 'fixture_bytes'):
                poll.pop(key)
            if i in (0, 5):
                with self.subTest(missing=i + 1):
                    self.reject_rehashed(rows, expected())
        self.assertEqual(reducer.Replay(rows).reduce(expected())['outcome'], 'prefix')
        rows.remove(polls[5])
        self.reject_rehashed(rows, expected())

    def test_recorded_inventory(self):
        data, _ = simulated_trace()
        events = list(map(json.loads, data.splitlines()))
        close = next(e for e in events if e['event'] == 'ms140_store_close')
        close['inventory'] = {}
        close['stats'].update(live_count=0, live_bytes=0)
        self.reject_rehashed(events, expected())
        events = list(map(json.loads, data.splitlines()))
        settled = next(e for e in events if e['event'] == 'ms148_settled')
        settled['mutation_count'] -= 1
        self.reject_rehashed(events, expected())
        events = list(map(json.loads, data.splitlines()))
        close = next(e for e in events if e['event'] == 'ms140_store_close')
        deleted = next(m for m in close['mutations'] if m['method'] == 'DELETE')
        deleted['before'][deleted['keys'][0]] += 1
        self.reject_rehashed(events, expected())

    def test_metadata_conflict(self):
        data, _ = simulated_trace()
        for overlap in (True, False):
            events = list(map(json.loads, data.splitlines()))
            close = next(e for e in events if e['event'] == 'ms140_store_close')
            mutations = close['mutations']
            index = next(i for i, m in enumerate(mutations) if '/manifest/' in m['keys'][0])
            winner = mutations[index]
            key, = winner['keys']
            conflict = dict(winner, status=412, started_ns=winner['started_ns'] - 2,
                            ended_ns=winner['started_ns'] + (1 if overlap else -1), after={key: None})
            mutations.insert(index, conflict)
            for e in events:
                if e['event'] in ('ms140_store_close', 'ms148_complete'):
                    stats = e['stats']
                    stats['requests'] += 1
                    stats['operations']['PUT']['requests'] += 1
                    stats['request_budget']['product'] += 1
                    stats['request_budget']['total'] += 1
                elif e['event'] == 'ms148_settled':
                    e['mutation_count'] += 1
            events[-1]['mutation_bytes'] += 768 + 3 * len(key)
            events[-1]['mutations'] += 1
            if overlap:
                self.assertEqual(reducer.Replay(events).reduce(expected())['outcome'], 'prefix')
            else:
                self.reject_rehashed(events, expected())

    def test_resource_evidence(self):
        data, _ = simulated_trace()
        for kind in ('rss', 'budget', 'work', 'polls'):
            with self.subTest(kind=kind):
                events = list(map(json.loads, data.splitlines()))
                value = next(e['value'] for e in events if e.get('kind') == 'resume')
                if kind == 'rss':
                    high = next(e for e in events if e['event'] == 'child_high_water')
                    high['cumulative_peak_rss_bytes'] = (384 << 20) + 1
                elif kind == 'budget':
                    value['ledger']['budget']['confirmed'][0] += 1
                elif kind == 'work':
                    value['work']['activation_charged'] = 1_789_226_155
                else:
                    value['polls']['due'] = -1
                self.reject_rehashed(events, expected())

    def test_accounting_and_time_mutations(self):
        data, _ = simulated_trace()
        for kind in ('admission', 'spendable', 'confirmation', 'manifest', 'last_wal', 'activation'):
            with self.subTest(kind=kind):
                events = list(map(json.loads, data.splitlines()))
                settlement = next(e for e in events if e['event'] == 'ms148_settled')
                resume = next(e['value'] for e in events if e.get('kind') == 'resume')
                if kind == 'admission':
                    resume['data_admission'] = 'version reserve'
                elif kind == 'spendable':
                    resume['ledger']['budget']['spendable']['wal'] = 0
                elif kind == 'confirmation':
                    settlement['confirmed_before'][0] += 1
                elif kind == 'manifest':
                    resume['ledger']['startup_manifest'] -= 1
                elif kind == 'activation':
                    resume['work']['activation_charged'] = 1
                else:
                    refs = settlement['refs']
                    refs['inventory']['last_wal_id'] = refs['highwaters']['wal_id'] = 100
                self.reject_rehashed(events, expected())
        for name in ('ms148_verified', 'ms148_opened', 'ms148_settled', 'ms148_resumed'):
            with self.subTest(latency=name):
                events = list(map(json.loads, data.splitlines()))
                next(e for e in events if e['event'] == name)['elapsed_ns'] = 1
                self.reject_rehashed(events, expected())

    def test_trace_cap_reserves_fixture_diagnostics(self):
        trace = live.Trace(io.StringIO())
        trace.used = live.TRACE_BYTES - (80 << 20)
        with self.assertRaises(AssertionError):
            trace.write('overflow')
        with redirect_stdout(trace):
            for kind in ('failure', 'ms140_pending_mutations', 'reconciliation_required', 'key_custody'):
                live.proof.record(kind)
        self.assertEqual(len(trace.stream.getvalue().splitlines()), 4)
        self.assertLess(trace.used, live.TRACE_BYTES)

    def test_long_history_headroom(self):
        trace = live.Trace(io.StringIO(), long=True)
        self.assertEqual((trace.limit, trace.reserve), (2 << 30, 320 << 20))
        trace.used = trace.limit - (640 << 20)
        requests = dict(product=1048576 - 8192, control=1792 - 64, cleanup=0, refused=0)
        stats = dict(request_budget=requests, live_count=512, live_bytes=32 << 20)
        bucket = SimpleNamespace(
            stats=lambda: stats, mutation_truncated=False, mutation_limit=262144,
            mutation_byte_limit=256 << 20, mutation_bytes=252 << 20,
            mutation_events=range(262144 - 4096),
            request_budget=SimpleNamespace(product_limit=1048576, control_limit=2048, cleanup_reserve=256))
        run = SimpleNamespace(bucket=bucket, deadline=live.time.monotonic() + 90, check_postgres_disk=lambda: 0)
        args = SimpleNamespace(uninterrupted=True, arm='ordinary', size=32)
        history = live.History(run, args, None, None, trace)
        history.record = lambda *a, **kw: None
        history.offers, history.admission = 1, 'available'
        history.ids = {'wal': 8, 'sequence': 135}
        history.guard()
        for change in (patch.dict(requests, product=requests['product'] + 1),
                       patch.dict(requests, control=requests['control'] + 1),
                       patch.object(bucket, 'mutation_bytes', bucket.mutation_bytes + 1),
                       patch.object(bucket, 'mutation_events', range(262144 - 4095)),
                       patch.object(trace, 'used', trace.used + 1)):
            with change, self.assertRaisesRegex(live.Cutoff, 'fixture headroom'):
                history.guard()
        history.offers = 0
        history.record = lambda *a, **kw: trace.write('x')
        with self.assertRaisesRegex(live.Cutoff, 'fixture headroom'):
            history.guard()
        trace.used, history.offers = 0, 1
        args.uninterrupted = False
        history.storage = dict(confirmed=[0, 0], dispatched=[0, 0])
        history.sample_storage = lambda: history.storage
        history.build_admission = True
        for stage, count in (('projection', 10), ('pressure', 384), ('before-build', 61)):
            stats['live_count'] = count
            history.remaining = 1024 if stage == 'projection' else 4096
            calls = []

            def spend(reason, **kw):
                calls.append(reason)
                history.remaining = 4096
                requests['product'] += 1

            history.service = history.settle = spend
            with self.subTest(stage), patch.dict(requests), self.assertRaisesRegex(live.Cutoff, 'fixture headroom'):
                history.guard(build=stage == 'before-build')
            self.assertEqual(calls, [stage])

    def test_long_trace_keeps_failure_records(self):
        trace = live.Trace(io.StringIO(), long=True)
        key = 'x' * 93
        mutation = dict(started_ns=10**18, ended_ns=10**18 + 1, method='MULTI_DELETE',
                        keys=[key], request_bytes=1024, before={key: 4096}, marker=False,
                        status=200, delivery='delivered', outcome='response', after={key: None})
        self.assertLess(len(json.dumps(mutation)) + 2, 512 + 256 + 3 * len(key))
        trace.used = trace.limit - 2 * trace.reserve
        with redirect_stdout(trace):
            live.proof.record('ms140_store_close', mutations=[mutation])
            trace.used = trace.limit - trace.reserve
            with self.assertRaises(AssertionError):
                trace.write('overflow')
            live.proof.record('ms140_pending_mutations', mutations=[mutation])
            for kind in ('failure', 'reconciliation_required', 'key_custody'):
                live.proof.record(kind)
        self.assertEqual(len(trace.stream.getvalue().splitlines()), 5)
        self.assertTrue(trace.stream.getvalue().endswith('\n'))

    def test_reader_uses_registered_line_cap(self):
        for long, cap in ((False, 96), (True, 320)):
            sizes = []

            def truncated(size):
                sizes.append(size)
                return b'scenario ms148'

            path = SimpleNamespace(open=lambda mode: nullcontext(SimpleNamespace(readline=truncated)))
            with self.assertRaisesRegex(AssertionError, 'trace framing'):
                list(reducer.records(path, '0' * 64, long=long))
            self.assertEqual(sizes, [cap << 20])

    def test_resume_census(self):
        data, _ = simulated_trace()
        # Carry the forged balance through every subsequent counter. Even a matching
        # startup pair cannot erase the selected catalog, head, images and indexes.
        for credit, change_startup, change_manifest in ((1, False, False), (1, True, False), (52, True, True)):
            with self.subTest(credit=credit, change_startup=change_startup):
                events = list(map(json.loads, data.splitlines()))
                start = next(i for i, e in enumerate(events) if e.get('kind') == 'resume')
                for event in events[start:]:
                    if 'remaining' in event:
                        event['remaining'] += credit
                    if event['event'] == 'ms148_observed':
                        ledger = event['value']['ledger']
                        ledger['remaining'] += credit
                        ledger['startup_remaining'] += credit if change_startup else 0
                        ledger['startup_manifest'] += int(change_manifest)
                    if event['event'] == 'ms148_settled':
                        event['refs']['verified_remaining'] += credit
                self.reject_rehashed(events, expected())

    def test_missing_timeout(self):
        def skip(history):
            history.open()
            history.rotate()
            history.settle('timeout')
            return 'control'

        with tempfile.TemporaryDirectory() as tmp, patch.object(live.History, 'exercise', skip):
            data, _ = simulated_trace('lifecycle', tmp, 'timeout')
        self.reject_rehashed(list(map(json.loads, data.splitlines())), expected('lifecycle', 'timeout'))

    def test_trace_roundtrip_and_mutants(self):
        data, digest = simulated_trace()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'trace'
            path.write_bytes(data)
            result = reducer.Replay(reducer.records(path, digest)).reduce(expected())
            self.assertEqual([result['outcome'], result['offers'], result['services']], ['prefix', 12, 1])
            with self.assertRaises(AssertionError):
                list(reducer.records(path, '0' * 64))
            path.write_bytes(data[:-1])
            with self.assertRaises(AssertionError):
                list(reducer.records(path, hashlib.sha256(data[:-1]).hexdigest()))
            events = [json.loads(line) for line in data.splitlines()]
            delayed = deepcopy(events)
            drop = next(i for i, row in enumerate(delayed) if row['event'] == 'dropped')
            for row in delayed[drop:]:
                row['ns'] += 180 * 10**9
            self.reject_rehashed(delayed, expected())
            for name in ('feedback', 'ms148_observed', 'ms148_verified', 'ms148_excluded',
                         'cleanup_verified', 'ms148_complete'):
                pos = next(i for i, e in enumerate(events) if e['event'] == name)
                with self.subTest(name=name), self.assertRaises(AssertionError):
                    reducer.Replay(events[:pos] + events[pos+1:]).reduce(expected())
                with self.subTest(duplicate=name), self.assertRaises(AssertionError):
                    reducer.Replay(events[:pos+1] + events[pos:]).reduce(expected())
            close = next(e for e in events if e['event'] == 'ms140_store_close')
            mutations = close['mutations']
            write = mutations.pop()
            with self.assertRaises(AssertionError):
                reducer.Replay(events).reduce(expected())
            mutations.append(write)
            mutations[0], mutations[1] = mutations[1], mutations[0]
            with self.assertRaises(AssertionError):
                reducer.Replay(events).reduce(expected())
            mutations[0], mutations[1] = mutations[1], mutations[0]
            event = next(e for e in events if e.get('kind') == 'data')
            event['value']['ledger']['data']['wal_rows'] += 1
            with self.assertRaises(AssertionError):
                reducer.Replay(events).reduce(expected())


if __name__ == '__main__':
    unittest.main()

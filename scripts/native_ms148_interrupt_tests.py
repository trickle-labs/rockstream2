"""Offline regressions. No database, Silo daemon or worker is launched."""
import hashlib
import io
import json
import re
import tempfile
import threading
import unittest
from collections import Counter
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import native_ms148_interrupt as faults
import native_ms148_reduce as reducer
import native_ms148_sustain as live
import native_ms148_sustain_tests as controls
from native_ms148_sustain_tests import model


def registration(case):
    expected = controls.expected('delivery' if case in faults.DELIVERY else 'ordinary')
    expected.prefix = None
    return expected


def check(events, case, size):
    return faults.replay(events, case, size, registration(case))


def simulated(case='seed', directory=None, *, setup_seconds=0):
    """Drive a real History through a synthetic seed, lag or SQLite lost-Ack fork."""
    run = SimpleNamespace(ms147=True, slot='wfslot', case='ms140', sql=lambda _: live.time.time_ns(), epoch=1 if case == 'seed' else 0,
                          ms140_credentials=['fixture'], states={}, client=0, remaining=8153,
                          pending=None, view=None, last_drain_reconciled=True,
                          check_budget=lambda _: None)
    stats = dict(operations={}, live_count=0, live_bytes=0, peak_count=6, peak_bytes=800,
                 request_budget=dict(total=7, product=0, control=7, cleanup=3, refused=0,
                                     product_stopped=False, control_stopped=False),
                 failed_deletes=0, containment_stops=0, transport_failure_total=0,
                 operations_inflight=0, wire_handler_iterations=0)
    bucket = SimpleNamespace(name='b', stats=lambda: stats, mutation_truncated=False,
                             mutation_events=[], pending_puts={}, unresolved_puts=set(), active=lambda: 0)
    run.bucket = bucket
    # The simulated CLOCK_MONOTONIC epoch deliberately differs from the
    # trace epoch. Only elapsed intervals may be compared across them.
    elapsed = 0
    clock = live.now

    def now():
        return clock() + elapsed

    def advance(seconds):
        nonlocal elapsed
        elapsed += round(seconds * faults.SECOND)

    record = live.proof.record
    refs = dict(head=dict(id=2, l0=[], compacted=[], segments=[], external_dbs=[],
                          writer_epoch=2, compactor_epoch=1, last_l0_seq=1, replay_after_wal_id=1),
                protected=[], inventory=dict(manifest_revision=2, compactions_revision=1,
                                              last_wal_id=1, verified_suffix_files=0),
                gc=dict(compactions_compactor_epoch=1, compactions_revision=1, compactions=[]),
                highwaters=dict(manifest_revision=2, compactions_revision=1, writer_epoch=2,
                                compactor_epoch=1, sequence_row=1, wal_id=1, sorted_run_id=0),
                verified_remaining=8153)
    if case == 'held':
        refs['head'].update(id=4, writer_epoch=4)
        refs['inventory'].update(manifest_revision=4)
        refs['highwaters'].update(manifest_revision=4, writer_epoch=4)
    current, mutations = {}, []
    bucket.inventory = bucket.inventory_snapshot = current.copy
    run.price = run.wal = 0

    def persist(key, size):
        prior = current.get(key)
        if size is None:
            del current[key]
        else:
            current[key] = size
        mutation = dict(method='DELETE' if size is None else 'PUT', keys=[key], request_bytes=size or 0,
                        status=204 if size is None else 200, outcome='response', delivery='delivered',
                        started_ns=live.now(), ended_ns=live.now(), before={key:prior}, after={key:size})
        mutations.append(mutation)
        bucket.mutation_events.append(mutation)
        stats.update(live_count=len(current), live_bytes=sum(current.values()))
        stats['peak_count'] = max(len(current), stats['peak_count'])
        stats['peak_bytes'] = max(sum(current.values()), stats['peak_bytes'])
        run.price += 768 + 3 * len(key)

    def wal():
        run.wal += 1
        persist(f'ms147-v1/b/wal/{run.wal:020}.sst', 100)

    def checkpoint():
        refs['head']['replay_after_wal_id'] = run.wal
        refs['inventory']['last_wal_id'] = refs['highwaters']['wal_id'] = run.wal
        keys = live.proof.reference_keys(run, refs) | live.active_metadata(run, refs)
        for key in sorted(current.keys() - keys):
            persist(key, None)
        for key in sorted(keys - current.keys()):
            persist(key, 10)

    def capture(state):
        state['lineage'].update(mapping=1, gap=None, gaps=[])
        run.state = state
        run.seq = state['sequence']
        run.states[run.seq] = state
        run.q4 = Counter({(row[0],): 1 for row in state['sales']['rows']})
        record('oracle', expected=state)
        return state

    def change(old, sql, keys, *, writer):
        wal()
        seq = old['sequence'] + 1
        new = model(seq)
        images = list(old['lineage']['images'])
        orders = {key: [customer, cents] for key, customer, cents in
                  (r['O'] for r in images if 'O' in r)}
        if sql.startswith('DELETE'):
            del orders[101]
            orders[104] = [9, 400]
        else:
            field, value, key = re.fullmatch(
                r'UPDATE orders SET (customer_id|amount)=(\d) WHERE order_id=(\d+);', sql).groups()
            orders[int(key)][int(field == 'amount')] = int(value) * (100 if field == 'amount' else 1)
        rows = [r for r in images if 'C' in r] + [{'O':[k, *v]} for k, v in sorted(orders.items())]
        new['lineage'].update(images=rows, receipt=[new['cut'], seq, live.proof.receipt(images, rows, keys)])
        new['orders']['rows'] = [[i, n, n] for i, (_, n) in sorted(orders.items())]
        sales = []
        for row in rows[:-3]:
            customer, name = row['C']
            values = [n for cid, n in orders.values() if cid == customer]
            if values:
                sales.append([name, len(values), str(sum(values))])
        new['sales']['rows'] = sorted(sales)
        new['r2']['rows'] = new['r4']['rows'] = [[r, n] for r, n, _ in sorted(sales)]
        new['r3']['rows'] = new['r5']['rows'] = [[r, a] for r, _, a in sorted(sales)]
        run.debit, run.batch = (7, 7) if len(keys) == 2 else live.data_rows(old, new)
        run.remaining -= run.debit
        return capture(new)

    def ask(cmd=None):
        if cmd is None:
            return dict(ready=run.state['cut'] if run.states else model(1)['cut'])
        if cmd.startswith('app '):
            op = cmd.split()[5]
            expired = case == 'absolute' and run.client == 1 and run.epoch == 2
            if run.client and run.acked and (expired or run.seq - run.acked > 3) and op != 'register':
                value = dict(error='RS_CURSOR_EXPIRED', sqlstate='55000', last=run.acked,
                             earliest=run.seq, resnapshot=True)
                if op == 'status':
                    value.update(generation=run.client, request=run.request)
                return value
            if op == 'renew':
                wal()
                run.request += 1
                run.remaining -= 1
                return dict(status='renewed')
            if op in ('register', 'ack', 'cancel'):
                wal()
            upper = run.seq
            try:
                if run.client and run.acked and op in ('pull', 'ack') and upper > run.acked:
                    run.seq = run.acked + 1
                    run.state = run.states[run.seq]
                with patch.object(controls, 'model', side_effect=run.states.__getitem__):
                    return controls.app(run, cmd)
            finally:
                run.seq, run.state = upper, run.states[upper]
        if cmd in ('protect 1', 'release 1'):
            wal()
            run.remaining -= 1
            if cmd == 'release 1':
                run.pin = {'error': 'RS_SNAPSHOT_EXPIRED'}
                return dict(status='released', id=1)
            run.pin = dict(status='protected', id=1, cut=run.state['cut'], rows=run.state['sales']['rows'])
            return run.pin
        if cmd == 'protected 1':
            return run.pin
        if cmd in ('begin', 'end'):
            return {'ok': True}
        if cmd == 'sales':
            return run.states[1]['sales']
        if cmd == 'grant 0 1 1':
            run.remaining -= 1
            wal()
            return dict(status='granted', revision=1)
        if cmd == 'lineage':
            return run.state['lineage']
        if cmd in ('maintain', 'collect'):
            if cmd == 'maintain' and run.epoch == refs['head']['writer_epoch']:
                checkpoint()
            return dict(cut=run.state['cut'])
        if cmd == 'references':
            return refs
        if cmd == 'verify 1':
            return dict(status='verified', operation=1, copied=32)
        if cmd.startswith(('build ', 'activate ')):
            wal()
            run.remaining -= 33
            if cmd.startswith('build'):
                run.pending = 1
                return dict(status='pending', operation=1)
            run.pending, run.view = None, 1
            return dict(status='active', operation=1)
        if cmd != 'ledger':
            raise AssertionError(cmd)
        value = dict(run.state)
        receipt = value.pop('lineage')['receipt']
        view = dict(query=4, generation=run.view, plan='indexed', types=['text'], scale=2,
                    sequence=value['sequence'], cut=value['cut'], rows=live.serialize_bag(run.q4))
        ids = dict.fromkeys(('manifest', 'compactions', 'writer_epoch', 'compactor_epoch',
                            'sequence', 'wal', 'sorted_run'), 500)
        used = run.wal - run.baseline
        budget = dict(terminal_wal=run.pending, remaining=ids, spendable=ids, successor=None,
                      dispatched=[used, used*100], confirmed=[used, used*100], attempts=used,
                      successor_puts=0, work=[10, 10, 10], control=[1, 1, 1], pending_denial=None, ready_tail=896)
        return dict(value, data_admission='available', build_admission=True, queued=0,
                    polls=dict(due=0, pending=0, grace=0),
                    work=dict(activation_charged=400_000_000, charged=0, last_sales=1, last_filtered=None),
                    peak_queued=0, source_restart_lag=0, view=view if run.view else {'error': 'absent'},
                    ledger=dict(epoch=run.epoch, remaining=run.remaining, l0=[],
                                startup_remaining=run.startup, startup_manifest=run.epoch - 1, startup_compacted=[],
                                budget=budget,
                                data=dict(rows=32, bytes=1200, receipt=receipt,
                                          wal_rows=run.debit, batch_rows=run.batch)))

    def close():
        manifest = f'ms147-v1/b/manifest/{run.epoch:020}.manifest'
        if manifest not in current:
            persist(manifest, 10)
        counts = Counter(e['method'] for e in bucket.mutation_events)
        stats.update(operations={k:dict(requests=n) for k, n in counts.items()}, requests=sum(counts.values()))
        stats['request_budget'].update(total=stats['requests'] + 7, product=stats['requests'])
        record('ms140_store_close', truncated=False, inventory=bucket.inventory(), mutations=mutations, stats=stats)
        mutations.clear()

    def high_water():
        record('child_high_water', cumulative_peak_rss_bytes=100, cumulative_child_cpu_seconds=1.)

    def inventory(name, before, **fields):
        record(name, before=before, after=current, operations=stats['operations'],
               live=[stats['live_count'], stats['live_bytes']], peak=[stats['peak_count'], stats['peak_bytes']],
               failed_deletes=0, transport_failures={}, protected=[], **fields)

    def kill(_run, mode, site):
        record('start', worker=1, mode=mode, fault=site)
        wal()
        raw = f"OWNER_EPOCH 1\nHIT {site}".encode()
        record('fault_gate', mode=mode, fault=site, sites=[site], bytes=len(raw), digest=hashlib.sha256(raw).hexdigest(),
               manifest_epoch_before=None, manifest_epoch_after=None, object_failures=[], object_failure_total=0)
        record('ms140_exit', code=-9, worker=1, mode=mode, guard=None)
        high_water()
        close()
        inventory('interrupted_inventory', {}, prior_operations={}, mode=mode, fault=site)

    @contextmanager
    def process(mode, **kwargs):
        run.epoch += 1
        run.baseline = run.wal
        worker = 6 if case == 'held' and mode == 'resume' else run.epoch
        record('start', worker=worker, mode=mode, fault=kwargs.get('fault'))
        run.startup = 8192 if mode == 'init' else run.remaining
        wal()
        yield ask, None
        if kwargs.get('kill'):
            record('ms140_exit', code=-9, worker=2 if case == 'held' else worker, mode=mode, guard=None)
            run.ordinal = 0
        high_water()
        if not kwargs.get('delayed'):
            close()

    def held(h, name):
        h.open(fault='manual', kill=True, delayed=True)
        prior = h.state['cut']
        h.state = change(h.state, 'UPDATE orders SET amount=3 WHERE order_id=101;', [('O', 101)], writer=None)
        late = mutations[-1]
        record('ms140_held_stop', handlers=1, operations=1, before=2, requests=2)
        for worker, reason in ((2, 'owner busy'), (3, 'exclusion required')):
            record('start', worker=worker, mode='resume', fault=None)
            high_water()
            record('rejected', mode='resume', reason=reason)
            if worker == 2:
                h.worker.close()
        late.update(ended_ns=live.now(), outcome='ambiguous', delivery='unobserved')
        close()
        h.record('d_late', event_wal=late)
        with patch.object(run, 'slot_status', return_value=dict(active=False, confirmed=prior)):
            faults.excluded(h, prior)
            run.epoch = 2
            started = live.now()
            record('start', worker=4, mode='inspect-stale', fault=None)
            wal()
            high_water()
            close()
            h.record('d_inspection', cut=h.state['cut'], epoch=2, elapsed_ns=live.now() - started)
            before = dict(current)
            run.epoch = 3
            record('start', worker=5, mode='drain', fault=None)
            record('drain_result', continuation_before='Low', continuation='Low', ready_tail=709,
                   files=0, epoch=3, next_wal=4, manifest_epoch_before=2, owner_epoch_before=2, replay_after=3)
            high_water()
            close()
            inventory('drain_inventory', before, fault=None, interrupted_inventory=current, new_objects=None)
            faults.excluded(h, prior)
        run.debit = run.batch = 0
        h.open(fault='redeliver')
        h.observe('duplicate')
        h.record('d_duplicate', cut=h.state['cut'], sequence=h.state['sequence'], owner=mutations[-1]['keys'][0])

    def snapshot():
        record('slot_initial', slot='wfslot', confirmed=150, positions=[150]*3)
        return capture(model(1))

    run.snapshot = snapshot
    run.debit = run.batch = 0
    run.change, run.process = change, process
    run.feedback = lambda cut: record('feedback', slot='wfslot', cut=cut, confirmed=cut, active=True, lag=1, positions=[cut]*3)
    run.slot_status = lambda: dict(active=False, confirmed=run.state['cut'])
    run.drop = lambda cut: record('dropped', slot='wfslot', cut=cut)
    args = SimpleNamespace(size=32, arm='delivery' if case in faults.DELIVERY else 'ordinary',
                           prefix=None, uninterrupted=False, interrupt=case, control=None)
    trace = live.Trace(io.StringIO())
    h = live.History(run, args, directory, None, trace)
    with redirect_stdout(trace), patch.object(live.time, 'sleep', advance), patch.object(
            live.time, 'monotonic_ns', now), patch.object(live, 'now', now), patch.object(
            faults, 'now', now), patch.object(faults, 'lease_clock', lambda: now() + 10**15), patch.object(
            live, 'snapshot', side_effect=lambda *_: run.q4), patch.object(
                faults.proof, 'interrupt_at', kill), patch.object(
                faults, 'committed', held if case == 'held' else faults.committed):
        pins = registration(case)
        record('fixture_start', fixture_id='fixture', revision=pins.revision, binary_sha256=pins.binary_sha256,
               image=live.proof.SILO_IMAGE, case='ms140', count=5,
               daemon_id=pins.expected_daemon.split()[0], network_name='net')
        record('ms140_clock', origin_ms=12345, uncertainty_ms=100)
        record('ms140_store_open', inventory={})
        record('ms140_commit_clock', enabled=True)
        record('fixture_pin', source_revision=pins.revision, source_tree_sha256=pins.tree_sha256,
               binary_sha256=pins.binary_sha256, case='ms140',
               silo=dict(container_id='container', fixture_id='fixture', image_reference=live.proof.SILO_IMAGE,
                         network_name='net', network_id='network', network_peers=['container']),
               postgresql_version='180007', postgresql_settings_sha256=reducer.PG_SETTINGS,
               silo_image=live.proof.SILO_IMAGE, starting_inventory={},
               max_requests=16504 if case == 'absolute' else 8192,
               max_workers=20, max_seconds=300 if case == 'absolute' else 180, bucket='b')
        advance(setup_seconds)
        record('ms148_start', **vars(args), daemon=pins.expected_daemon, query=live.Q4_SQL, namespace='ms147-v1', bucket='b')
        with h.worker:
            try:
                faults.exercise(h, case)
            finally:
                if h.client:
                    h.client.close()
        close()
        record('silo_teardown', container_id='container', removed=True)
        record('silo_stop', container_id='container', returncode=0)
        record('silo_network_teardown', network_id='network', removed=True)
        record('cleanup_verified', fixture_id='fixture')
        record('ms148_complete', stats=stats, outcome='interrupt', mutations=len(bucket.mutation_events), mutation_bytes=run.price,
               prior_digest=trace.digest.hexdigest())
    return trace.stream.getvalue().encode(), trace.digest.hexdigest()


class TestInterrupt(unittest.TestCase):
    def test_held_write_spans_both_denials(self):
        data, _ = simulated('held')
        rows = list(map(json.loads, data.splitlines()))
        self.assertEqual(check(rows, 'held', 32)['followups'], 33)
        for field in ('started_ns', 'ended_ns'):
            rows = list(map(json.loads, data.splitlines()))
            rejected = next(e['ns'] for e in rows if e['event'] == 'rejected')
            late = next(e for e in rows if e['event'] == 'ms148_d_late')['event_wal']
            close = next(e for e in rows if e['event'] == 'ms140_store_close')
            mutation = next(m for m in close['mutations'] if m['outcome'] == 'ambiguous')
            late[field] = mutation[field] = rejected
            with self.subTest(field=field), self.assertRaises(AssertionError):
                check(rows, 'held', 32)

    def test_drain_and_duplicate_must_match_worker_and_storage(self):
        data, _ = simulated('held')
        for mutant in ('owners', 'watermark', 'duplicate', 'inspection', 'handoff', 'inventory'):
            rows = list(map(json.loads, data.splitlines()))
            result = next(e for e in rows if e['event'] == 'drain_result')
            if mutant == 'owners':
                result.update(epoch=777, manifest_epoch_before=776, owner_epoch_before=755)
            elif mutant == 'watermark':
                result.update(replay_after=876, next_wal=877)
            elif mutant == 'duplicate':
                next(e for e in rows if e['event'] == 'ms148_d_duplicate')['owner'] = 'missing'
            elif mutant == 'inspection':
                next(e for e in rows if e['event'] == 'ms148_d_inspection')['elapsed_ns'] = 1
            elif mutant == 'inventory':
                for e in rows:
                    if e['event'] == 'drain_inventory':
                        e['after'] = {}
            else:
                result['owner_epoch_before'] = 1
            with self.subTest(mutant=mutant), self.assertRaises(AssertionError):
                check(rows, 'held', 32)

    def test_terminal_funding_and_gate_consistency(self):
        data, _ = simulated('seed')
        for mutant in ('copy', 'admission', 'inventory', 'failures', 'exit', 'clock', 'gate in tail'):
            rows = list(map(json.loads, data.splitlines()))
            if mutant == 'copy':
                next(e for e in rows if e.get('command') == 'verify 1')['result']['copied'] = 0
            elif mutant == 'admission':
                [e for e in rows if e['event'] == 'ms148_observed'][-1]['value']['data_admission'] = 'version reserve'
            elif mutant == 'inventory':
                next(e for e in rows if e['event'] == 'interrupted_inventory').update(
                    before={'wrong':1234}, after={}, failed_deletes=2)
            elif mutant == 'failures':
                next(e for e in rows if e['event'] == 'fault_gate').update(
                    object_failures=[{'status':500}], object_failure_total=1)
            elif mutant == 'exit':
                next(e for e in rows if e['event'] == 'ms140_exit').update(
                    mode='drain', worker=500, guard='invalid online binding')
            elif mutant == 'clock':
                next(e for e in rows if e['event'] == 'ms148_verified').update(
                    source_commit_unix_ns=1, verified_unix_ns=10**20)
            else:
                rows.insert(-3, dict(event='drain_fault_gate', ns=rows[-3]['ns']))
            with self.subTest(mutant=mutant), self.assertRaises(AssertionError):
                check(rows, 'seed', 32)

    def test_registered_boundaries(self):
        self.assertEqual(len(set(faults.CASES) - {'stalled'}), 24)
        for case in faults.CASES:
            exits = [] if case in ('stalled', 'dependency') else [-9]
            schedule = faults.barriers(case)
            faults.verify_barriers(case, schedule, exits)
            with self.subTest(case=case), self.assertRaises(AssertionError):
                faults.verify_barriers(case, schedule[:-1], exits)
            self.assertLessEqual(faults.prefix(case).count('data'), 5)
            turns = faults.timeline(case)
            launches = faults.schedule(case)
            self.assertEqual(turns.count('start'), sum(isinstance(x, tuple) for x in launches))
            self.assertEqual(turns.count('child_high_water'), turns.count('start') - 1)
            self.assertEqual(turns.count('ms140_store_close'), launches.count('close'))
            self.assertEqual(turns.count('d_quiescent'), launches.count('excluded'))
            self.assertEqual(turns.count('d_control'), len(faults.commands(case, 1, 2)))

    def test_interrupted_intent_identity_and_deadline(self):
        for case, event in (('build', 'build 1 0 150'), ('drop', 'drop 2 1 150'),
                            ('activate', 'activate 1 150'), ('cancel', 'cancel 1')):
            row = dict(site=case + '-durable', command=event)
            faults.check_hit(case, 150, row)
            with self.subTest(case=case), self.assertRaises(AssertionError):
                faults.check_hit(case, 150, dict(row, command='cancel 9'))
        one, three = [dict(plan='indexed', generation=i) for i in (1, 3)]
        for case, op, phase, parent, active in (
            ('build', 1, 'pending', None, None), ('tail4', 1, 'pending', None, None),
            ('cancel', 1, 'cancelled', None, None), ('activate', 1, 'active', None, one),
            ('drop', 2, 'dropped', one, None), ('rebuild', 3, 'active', None, three)):
            row = dict(operation=op, status=phase, parent=parent, active=active,
                       started_ms=777 if phase == 'pending' else None)
            faults.recovered_intent(case, row, {1:777})
            for mutation in (dict(operation=op + 1), dict(parent=three), dict(active={'generation':9}),
                             dict(started_ms=0), dict(started_ms=778)):
                with self.subTest(case=case, change=mutation), self.assertRaises(AssertionError):
                    faults.recovered_intent(case, dict(row, **mutation), {1:777})

    def test_rejection_follows_each_cold_intent(self):
        for case in faults.LIFECYCLE:
            stale = [cmd for cmd, status in faults.commands(case, 150, 350)
                     if status == 'rejected' and cmd.startswith('activate ')]
            if case in ('activate', 'rebuild'):
                expected = ['activate 1 149'] if case == 'activate' else ['activate 1 150', 'activate 3 149']
            elif case == 'drop':
                expected = ['activate 1 150', 'activate 2 150']
            else:
                expected = ['activate 1 150'] if case == 'pressure' else ['activate 1 350']
            self.assertEqual(stale, expected)

    def test_physical_evidence_binds_sst_and_held_duration(self):
        run = SimpleNamespace(case='ms140', ms147=True, bucket=SimpleNamespace(name='b'))
        keys = [f'ms147-v1/b/compacted/{i}.sst' for i in range(5)]
        views = [dict(sst=dict(id=str(i))) for i in range(5)]
        head = dict(id=1, segments=[], external_dbs=[], compacted=[])
        for case in faults.PHYSICAL:
            flush = case == 'flush'
            count = 2 if flush else 5
            prior = dict(head=dict(head, l0=views[:1 if flush else 3]), protected=[])
            end = {'flush':91, 'output':91, 'selected':62, 'stalled':87}[case]
            writes = [dict(method='PUT', keys=[k], started_ns=10*i, ended_ns=10*i+1,
                           request_bytes=100, status=200, before={k:None}, after={k:100})
                      for i, k in enumerate(keys[:count])]
            if not flush:
                writes[-2].update(started_ns=43, ended_ns=45)
            target = writes[-1]
            target.update(started_ns=50, ended_ns=end, outcome='response', delivery='delivered')
            if case in ('flush', 'output'):
                target.update(outcome='ambiguous', delivery='unobserved')
            inventory = dict.fromkeys(keys[:count], 100)
            manifest = 'ms147-v1/b/manifest/00000000000000000002.manifest'
            inventory[manifest] = 400
            sst = dict(ns=60, case=case, before=prior, output=keys[count-1], puts=keys[1:2] if flush else keys[3:])
            runs = [dict(id=0, sst_views=views[4:])]
            refs = dict(head=dict(head, id=2, l0=[] if case == 'selected' else views[:4],
                                  compacted=runs if case == 'selected' else []), protected=[])
            frontier = dict(ns=70, refs=refs, inventory=inventory.copy(), output=keys[count-1])
            previous_manifest = dict(method='PUT', keys=['ms147-v1/b/manifest/00000000000000000001.manifest'],
                                     status=200, started_ns=33, ended_ns=35)
            split = 1 if flush else 3
            close = dict(mutations=writes[:split] + [previous_manifest] + writes[split:], inventory=inventory)
            if not flush:
                published = dict(method='PUT', keys=[manifest], request_bytes=400, status=200,
                                 outcome='response', delivery='delivered', started_ns=65, ended_ns=67)
                close['mutations'].append(published)

            def verify():
                faults.physical_evidence(case, run, sst, frontier, close, 40, 90, 85)

            verify()
            for mutation in (dict(status=412), dict(keys=['wrong']), dict(started_ns=61),
                             dict(ended_ns=88 if case == 'selected' else 81)):
                with self.subTest(case=case, change=mutation), patch.dict(target, mutation), self.assertRaises(AssertionError):
                    verify()
            with patch.dict(previous_manifest, ended_ns=51), self.assertRaises(AssertionError):
                verify()
            with patch.dict(prior['head'], l0=[]), self.assertRaises(AssertionError):
                verify()
            with patch.dict(prior['head'], compacted=runs), self.assertRaises(AssertionError):
                verify()
            with patch.dict(prior, protected=[prior['head']]), self.assertRaises(AssertionError):
                verify()
            if not flush:
                with patch.dict(refs['head'], id=1), patch.dict(
                        frontier['inventory'], {previous_manifest['keys'][0]:400}), self.assertRaises(AssertionError):
                    verify()
                for mutation in (dict(started_ns=41), dict(ended_ns=71), dict(status=412),
                                 dict(delivery='unobserved'), dict(request_bytes=399)):
                    with self.subTest(manifest=mutation), patch.dict(published, mutation), self.assertRaises(AssertionError):
                        verify()
                # A prior L0 and the new flush are both in the four-input set.
                # Swapping their identities must still invalidate the barrier.
                with patch.dict(prior['head'], l0=views[1:4]), patch.dict(
                        sst, puts=[keys[0], keys[4]]), self.assertRaises(AssertionError):
                    verify()
                with patch.dict(writes[-2], started_ns=39), self.assertRaises(AssertionError):
                    verify()
                with patch.dict(sst, puts=[keys[4]]), self.assertRaises(AssertionError):
                    verify()
                with patch.dict(frontier['inventory']):
                    del frontier['inventory'][manifest]
                    with self.assertRaises(AssertionError):
                        verify()
                with patch.dict(refs, protected=[prior['head']]), self.assertRaises(AssertionError):
                    verify()
                wrong = (dict(l0=views[4:], compacted=[]) if case == 'selected'
                         else dict(l0=[], compacted=[dict(id=0, sst_views=views[:4])]))
                with patch.dict(refs['head'], wrong), self.assertRaises(AssertionError):
                    verify()
                del frontier['inventory'][keys[3]]
                with self.assertRaises(AssertionError):
                    verify()

    def test_cold_selection_excludes_l0_and_orphan_outputs(self):
        output = 'ms147-v1/b/compacted/output.sst'
        for case in (*faults.OFFLINE, 'seed', 'after', 'held', 'flush', 'output', 'selected'):
            expected = ['output'] if case == 'selected' else []
            faults.cold_runs(case, output, expected)
            for mutant in (['l0'], [] if case == 'selected' else ['output']):
                with self.subTest(case=case, mutant=mutant), self.assertRaises(AssertionError):
                    faults.cold_runs(case, output, mutant)

    def test_sst_success_withheld_until_kill_then_drained(self):
        output = 'fixture/compacted/X.sst'
        listing = {}
        stats = dict(operations_inflight=0, wire_handler_iterations=0, transport_failure_total=0,
                     failed_deletes=0, containment_stops=0)
        b = SimpleNamespace(discard=threading.Event(), stats=lambda: stats,
                            active=lambda: 0, pending_puts={}, unresolved_puts=set(),
                            mutation_truncated=False, inventory=listing.copy, inventory_snapshot=listing.copy)
        order, answers = [], []

        def upstream(*_):
            listing[output] = 123
            order.append('durable')
            return 200, [], b''

        b._exchange = upstream
        wire = threading.Thread(target=lambda: answers.append(b._exchange('PUT', '/b/' + output, {}, b'')))

        def kill():
            self.assertTrue(wire.is_alive())
            order.append('kill')

        def drain():
            b.discard.set()
            wire.join(timeout=1)
            self.assertEqual(answers, [None])
            order.append('drain')

        run = SimpleNamespace(bucket=b, slot='wfslot', drain=drain, last_drain_reconciled=True,
                              slot_status=lambda: dict(active=False, confirmed=1))
        stdin = SimpleNamespace(write=lambda _: None, flush=wire.start)
        h = SimpleNamespace(run=run, state=dict(cut=1), worker=SimpleNamespace(close=kill),
                            child=SimpleNamespace(stdin=stdin, stdout=None),
                            open=lambda **_: order.append('open'), update=lambda: None,
                            record=lambda *_a, **_k: None, ask=lambda _: dict(head=dict(l0=[1])))
        with patch.object(faults.proof, 'check_id_highwater_sample'), patch.object(
                faults.proof, 'reference_keys', return_value=set()), patch.object(
                faults.select, 'select', return_value=([], [], [])):
            self.assertEqual(faults.physical(h, 'flush'), output)
        self.assertEqual(order, ['open', 'durable', 'kill', 'drain', 'open'])
        self.assertIs(b._exchange, upstream)

    def test_refusal_requires_object_pressure_with_funded_alternatives(self):
        def check_denial(objects=135, size=0, suffix=0, funded=True, versions=True):
            faults.physical_denial(dict(build_admission=versions, ledger=dict(
                budget=dict(pending_denial=[objects, size, suffix, funded]))))
        check_denial()
        for other in [dict(objects=134), dict(objects=80), dict(size=28 << 20),
                      dict(suffix=1), dict(funded=False), dict(versions=False)]:
            with self.subTest(other=other), self.assertRaises(AssertionError):
                check_denial(**other)

    def test_build_refusal_with_a_partial_wal_is_a_failure(self):
        events = []

        def ask(text):
            if text == 'references':
                return dict(head=dict(l0=[1, 2, 3]), gc=dict(compaction_low_watermark_ms=0))
            if text == 'ledger':
                return dict(build_admission=True, ledger=dict(budget=dict(pending_denial=[135, 100, 0, True])))
            if text == 'status':
                return dict(status='active')
            events.append(dict(method='PUT', keys=['fixture/wal/1.sst']))
            return dict(status='rejected')

        run = SimpleNamespace(bucket=SimpleNamespace(mutation_events=events, inventory=lambda: dict(a=1, b=1)),
                              slot_status=lambda: dict(confirmed=1))
        h = SimpleNamespace(run=run, state=dict(cut=1), ask=ask, observe=lambda _: None,
                            record=lambda *_a, **_k: None)
        with self.assertRaisesRegex(AssertionError, 'refused Build wrote WAL'):
            faults.refusal_boundary(h, 2, dict(status='active'), ({'a'}, 'b'))

    def test_reclamation_needs_confirmed_deletion_and_stock_cutoff(self):
        keys = {live.proof.fixture_ulid(i) + '.sst' for i in range(135)}
        future = live.proof.fixture_ulid(((1 << 48) - 1) << 80) + '.sst'
        gc = dict(compactions=[dict(status='Completed')], compaction_low_watermark_ms=25,
                  newest_l0_ms=20, min_age_ms=10)
        delete = dict(method='MULTI_DELETE', status=200, outcome='response', delivery='delivered',
                      keys=sorted(keys), before=dict.fromkeys(keys, 0), after=dict.fromkeys(keys))
        run = SimpleNamespace(bucket=SimpleNamespace(mutation_events=[delete]))
        h = SimpleNamespace(run=run, state=dict(cut=3), record=lambda *args, **kw: None,
                            settle=lambda _: (dict(gc=gc), {future: 0}))
        with patch.object(faults, 'activate') as retry:
            faults.restore(h, 2, (keys, future))
            retry.assert_called_once_with(h, 2)
            for field in ('compaction_low_watermark_ms', 'newest_l0_ms'):
                with patch.dict(gc, {field: 0}), self.assertRaisesRegex(AssertionError, 'eligible'):
                    faults.restore(h, 2, (keys, future))
            with patch.dict(delete, status=403), self.assertRaisesRegex(AssertionError, 'unreclaimed'):
                faults.restore(h, 2, (keys, future))
            retry.assert_called_once_with(h, 2)

    def test_inventory_matches_mutations_through_settlement_and_shutdown(self):
        data, _ = simulated()
        for target in ('counter', 'list', 'shutdown', 'before', 'after'):
            rows = list(map(json.loads, data.splitlines()))
            settled = next(e for e in rows if e['event'] == 'ms148_settled')
            close = [e for e in rows if e['event'] == 'ms140_store_close'][-2]
            if target == 'counter':
                settled['mutation_count'] += 1
            elif target == 'list':
                for event in rows:
                    if event['event'] in ('ms148_collection', 'ms148_settled'):
                        key = next(iter(event['inventory']))
                        event['inventory'][key] += 1
            elif target == 'shutdown':
                listing = close['inventory']
                a, b = list(listing)[:2]
                listing[a] += 1
                listing[b] -= 1
                next(e for e in rows if e['event'] == 'ms148_d_quiescent' and e['ns'] > close['ns'])['inventory'] = listing
            else:
                mutation = next(m for m in close['mutations'] if m['method'] == 'DELETE')
                mutation[target][mutation['keys'][0]] = 111
            with self.subTest(target=target), self.assertRaises(AssertionError):
                check(rows, 'seed', 32)

    def test_resource_controls_apply_through_settlement(self):
        data, _ = simulated()
        for cut in ('resume', 'data', 'settled'):
            for field in ('polls', 'work', 'startup_compacted', 'spendable'):
                rows = list(map(json.loads, data.splitlines()))
                value = next(e['value'] for e in rows if e.get('kind') == cut)
                if field == 'polls':
                    value['polls']['grace'] = -1
                elif field == 'work':
                    value['work']['activation_charged'] = 2_000_000_000
                elif field == 'spendable':
                    value['ledger']['budget']['spendable']['wal'] = 10**15
                else:
                    value['ledger'][field] = ['forged']
                with self.subTest(cut=cut, field=field), self.assertRaises(AssertionError):
                    check(rows, 'seed', 32)
        rows = list(map(json.loads, data.splitlines()))
        next(e for e in rows if e['event'] == 'ms148_settled')['confirmed_before'] = [0, 0]
        with self.assertRaises(AssertionError):
            check(rows, 'seed', 32)

    def test_forged_prefix_does_not_certify_followups(self):
        data, _ = simulated()
        for event, path, bad in (
            ('start', ('mode',), 'resume'),
            ('slot_initial', ('slot',), 'stale'),
            ('ms148_d_quiescent', ('slot', 'confirmed'), 0),
            ('ms148_d_quiescent', ('stats', 'transport_failure_total'), 1),
            ('ms140_store_close', ('mutations', 0, 'status'), 412),
            ('ms140_store_close', ('mutations', 0, 'request_bytes'), 0),
            ('ms148_opened', ('elapsed_ns',), 10**12),
            ('child_high_water', ('cumulative_peak_rss_bytes',), (384 << 20) + 1),
            ('ms148_observed', ('value', 'ledger', 'startup_remaining'), 8192),
            ('ms148_observed', ('value', 'ledger', 'startup_manifest'), 9),
            ('ms148_observed', ('value', 'ledger', 'startup_compacted'), ['omitted']),
            ('fixture_pin', ('source_tree_sha256',), 'f'*64),
            ('silo_teardown', ('removed',), False),
        ):
            rows = [json.loads(line) for line in data.splitlines()]
            item = next(row for row in rows if row['event'] == event)
            for field in path[:-1]:
                item = item[field]
            item[path[-1]] = bad
            with self.subTest(event=event, field=path), self.assertRaises(AssertionError):
                check(rows, 'seed', 32)
        rows = [json.loads(line) for line in data.splitlines()]
        i = next(i for i, e in enumerate(rows) if e['event'] == 'ms148_d_quiescent')
        with self.assertRaises(AssertionError):
            check(rows[:i] + [dict(event='ms148_unexpected')] + rows[i:], 'seed', 32)
        self.assertEqual(rows[i+1]['event'], 'start')
        rows[i], rows[i+1] = rows[i+1], rows[i]
        with self.assertRaises(AssertionError):
            check(rows, 'seed', 32)

    def test_outstanding_operation_blocks_resume(self):
        b = SimpleNamespace(active=lambda: 1, stats=lambda: {})
        run = SimpleNamespace(bucket=b, last_drain_reconciled=True,
                              slot_status=lambda: dict(active=False, confirmed=7))
        with self.assertRaisesRegex(AssertionError, 'predecessor'):
            faults.excluded(SimpleNamespace(run=run), 7)

    def test_delivery_prefix_requires_order_clock_and_storage_evidence(self):
        with tempfile.TemporaryDirectory() as root:
            data, _ = simulated('lag3', root)
        for mutant in ('operation', 'missing current', 'extra current', 'offer', 'startup', 'origin',
                       'age', 'storage', 'dispatch', 'attempts', 'registration', 'pin inventory',
                       'pin release', 'storage undercharge', 'storage bytes'):
            rows = list(map(json.loads, data.splitlines()))
            currents = [i for i, e in enumerate(rows) if e['event'] == 'ms148_current']
            if mutant == 'operation':
                [e for e in rows if e['event'] == 'ms140_fault_control' and e['operation'] == 'ack'][1]['operation'] = 'renew'
            elif mutant == 'missing current':
                rows.pop(currents[1])
            elif mutant == 'extra current':
                rows.insert(currents[0], rows[currents[0]])
            elif mutant == 'offer':
                i = next(i for i, e in enumerate(rows) if e['event'] == 'ms148_d_ready')
                rows.insert(i, dict(rows[i], event='ms148_offer'))
            elif mutant == 'startup':
                next(e for e in rows if e['event'] == 'ms148_opened' and e['mode'] == 'resume')['started_ns'] += 10**11
            elif mutant == 'origin':
                rows = [e for e in rows if e['event'] != 'ms140_clock']
            elif mutant == 'age':
                rows[currents[1]]['age_ns'] = 0
            elif mutant == 'registration':
                next(e for e in rows if e['event'] == 'ms148_registered')['started_ns'] += 10**11
            elif mutant == 'pin inventory':
                next(e for e in rows if e['event'] == 'ms148_d_pin')['during'] = {}
            elif mutant == 'pin release':
                next(e for e in rows if e['event'] == 'ms148_d_release')['retired'] = {}
            elif mutant in ('storage undercharge', 'storage bytes'):
                for e in rows:
                    if e['event'] == 'ms140_exit':
                        break
                    if e['event'] == 'ms148_observed':
                        b = e['value']['ledger']['budget']
                        b['confirmed'][1] = b['dispatched'][1] = 1 if mutant == 'storage undercharge' else 10**9
            else:
                for e in rows:
                    if e['event'] == 'ms148_observed':
                        b = e['value']['ledger']['budget']
                        b['attempts'] = 100000
                        if mutant != 'attempts':
                            b['dispatched'] = [100000, 10**10]
                        if mutant == 'storage':
                            b['confirmed'] = b['dispatched']
                    if e['event'] == 'ms148_settled' and mutant == 'storage':
                        e['confirmed_before'] = [100000, 10**10]
            with self.subTest(mutant=mutant), self.assertRaises(AssertionError):
                check(rows, 'lag3', 32)

    def test_continuation_identity_and_clocks(self):
        data, _ = simulated()
        for mutant in ('lineage', 'admission', 'offer', 'verified', 'gate', 'digest'):
            rows = list(map(json.loads, data.splitlines()))
            if mutant == 'lineage':
                [e for e in rows if e['event'] == 'oracle'][1]['expected']['lineage'].update(
                    source='foreign', mapping=9, sequence=-2, cut=1)
            elif mutant == 'admission':
                next(e for e in rows if e.get('kind') == 'resume')['value']['data_admission'] = 'version reserve'
            elif mutant == 'offer':
                next(e for e in rows if e['event'] == 'ms148_offer')['started_ns'] += 10**11
            elif mutant == 'verified':
                next(e for e in rows if e['event'] == 'ms148_verified')['elapsed_ns'] = -1
            elif mutant == 'digest':
                altered = b'OWNER_EPOCH 5\nHIT owner-durable'
                next(e for e in rows if e['event'] == 'fault_gate')['digest'] = hashlib.sha256(altered).hexdigest()
            else:
                next(e for e in rows if e['event'] == 'fault_gate')['lines'] = ['OWNER_EPOCH 50', 'HIT owner-durable']
            with self.subTest(mutant=mutant), self.assertRaises(AssertionError):
                check(rows, 'seed', 32)

    def test_exact_lag_limit_and_expired_resnapshot(self):
        for case, registrations in (('lag3', 1), ('lag4', 2)):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as root:
                data, _ = simulated(case, root)
                rows = [json.loads(line) for line in data.splitlines()]
                summary = check(rows, case, 32)
                self.assertEqual(summary['registrations'], registrations)
                marker = 'ms148_d_expired' if case == 'lag4' else 'ms148_d_pin'
                with self.assertRaises(AssertionError):
                    check([row for row in rows if row['event'] != marker], case, 32)
                event = next(e for e in rows if e['event'] == marker)
                target = event['expired'] if case == 'lag4' else event['pin']
                target['earliest' if case == 'lag4' else 'cut'] = 0
                with self.assertRaises(AssertionError):
                    check(rows, case, 32)

    def test_absolute_expiry_while_renewed_lease_is_current(self):
        with tempfile.TemporaryDirectory() as root:
            data, _ = simulated('absolute', root)
        rows = list(map(json.loads, data.splitlines()))
        self.assertEqual(check(rows, 'absolute', 32)['registrations'], 2)
        with tempfile.TemporaryDirectory() as root:
            late, _ = simulated('absolute', root, setup_seconds=190)
        with self.assertRaisesRegex(AssertionError, 'fixture accounting'):
            check(list(map(json.loads, late.splitlines())), 'absolute', 32)
        for wrong in (dict(max_requests=8192), dict(max_seconds=5400)):
            with patch.dict(next(e for e in rows if e['event'] == 'fixture_pin'), wrong), self.assertRaises(AssertionError):
                check(rows, 'absolute', 32)
        for mutant in ('early', 'late renewal', 'ordinary expiry', 'age', 'late registration'):
            rows = list(map(json.loads, data.splitlines()))
            expiry = next(row for row in rows if row['event'] == 'ms148_d_expired')
            registered, first, second, check_at = expiry['periods']
            if mutant == 'early':
                check_at[0] = registered[1] + 120 * faults.SECOND - 1
            elif mutant == 'late renewal':
                first[1] = registered[0] + 60 * faults.SECOND
            elif mutant == 'ordinary expiry':
                check_at[1] = second[0] + 60 * faults.SECOND
            elif mutant == 'age':
                expiry['age_ns'] = 60 * faults.SECOND
            else:
                next(e for e in rows if e['event'] == 'ms148_d_reregister')['started_ns'] += faults.SECOND
            with self.subTest(mutant=mutant), self.assertRaises(AssertionError):
                check(rows, 'absolute', 32)

    def test_lost_sink_ack_and_durable_replay(self):
        with tempfile.TemporaryDirectory() as root:
            data, _ = simulated('sink', root)
            rows = [json.loads(line) for line in data.splitlines()]
            summary = check(rows, 'sink', 32)
            self.assertEqual((summary['followups'], summary['registrations']), (33, 1))
            self.assertTrue((Path(root) / 'generation-1/application.sqlite3').is_file())
            i = next(i for i, row in enumerate(rows) if row['event'] == 'ms140_fault_applied' and row['replay'])
            with self.assertRaises(AssertionError):
                check(rows[:i] + rows[i+1:], 'sink', 32)
            j = max(i for i, row in enumerate(rows) if row['event'] == 'ms140_fault_applied')
            rows[j], rows[j+1] = rows[j+1], rows[j]
            with self.assertRaises(AssertionError):
                check(rows, 'sink', 32)

    def test_real_driver_simulated_seed_and_mutants(self):
        data, digest = simulated()
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'raw'
            path.write_bytes(data)
            summary = check(reducer.records(path, digest, interrupt=True), 'seed', 32)
            self.assertEqual(summary['followups'], 33)
            with self.assertRaises(AssertionError):
                check(reducer.records(path, '0'*64, interrupt=True), 'seed', 32)
        rows = [json.loads(line) for line in data.splitlines()]
        for name in ('fault_gate', 'ms140_exit', 'child_high_water', 'ms148_d_followup', 'ms148_d_replace',
                     'ms148_settled', 'dropped', 'cleanup_verified', 'ms148_complete'):
            i = next(i for i, row in enumerate(rows) if row['event'] == name)
            with self.subTest(missing=name), self.assertRaises(AssertionError):
                check(rows[:i] + rows[i+1:], 'seed', 32)
            with self.subTest(extra=name), self.assertRaises(AssertionError):
                check(rows[:i+1] + rows[i:], 'seed', 32)
        changed = next(row for row in rows if row.get('kind') == 'replace')
        changed['value']['ledger']['data']['wal_rows'] -= 1
        with self.assertRaises(AssertionError):
            check(rows, 'seed', 32)


if __name__ == '__main__':
    unittest.main()

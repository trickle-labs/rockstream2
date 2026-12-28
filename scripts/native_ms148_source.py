"""MS-148 Phase B. Disposable PostgreSQL 18.7 and pinned Silo only."""
import argparse
from contextlib import redirect_stdout
import hashlib
import json
import os
from pathlib import Path
import re
import select
import signal
import struct
import tempfile
import time

from native_lifecycle_fixture import DEFAULT_DAEMON, base, fixture, replacement as proof
from native_lifecycle_faults import fixed_schema
from native_ms140_supervisor import cold_inspection
import native_ms147_diagnostic as reference
from native_ms147_diagnostic import seed_unmatched_customers_sql

equal = base.equal
require = proof.require
VARIANTS = ('clean', 'identity', 'column')
COLUMNS = [('order_id', 20, -1), ('customer_id', 20, -1), ('amount', 1700, (18 << 16) + 6)]


def seed32(sql):
    sql(seed_unmatched_customers_sql(27))
    equal(len(proof.images(sql)), 32)


def catalog(sql):
    return json.loads(sql("""
        SELECT json_build_object('oid',c.oid::int,'identity',c.relreplident,
          'columns',json_agg(json_build_array(a.attnum,a.attname,a.atttypid::int,
                                             a.atttypmod,a.attnotnull) ORDER BY a.attnum))
        FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
        WHERE c.oid='public.orders'::regclass AND a.attnum>0 AND NOT a.attisdropped
        GROUP BY c.oid,c.relreplident
    """))


def relation(oid, identity):
    # pgoutput v1 has no attribute numbers. Diff the complete packet, including key flags.
    header = b'R' + struct.pack('!I', oid) + b'public\0orders\0' + identity.encode() + b'\0\3'
    return header + b''.join(
        bytes([int(i == 0 or identity == 'f')]) + name.encode() + b'\0' + struct.pack('!Ii', typ, mod)
        for i, (name, typ, mod) in enumerate(COLUMNS))


def check_frames(events, frames):
    index = 0
    previous = None
    parsed = []
    for event in events:
        xid, end = event['xid'], event['end']
        catalog_row = event['catalog']
        oid, identity = catalog_row['oid'], catalog_row['identity']
        group = []
        while index < len(frames) and frames[index][0] == xid:
            group.append(bytes.fromhex(frames[index][1]))
            index += 1
        codes = b''.join(frame[:1] for frame in group)
        changed = not parsed or catalog_row != parsed[-1]['catalog']
        equal(codes.decode(), 'BRUC' if changed else 'BUC')
        if codes == b'BRUC':
            previous = group[1]
        require(previous == relation(oid, identity), 'wrong retained relation mapping')
        begin, update, commit = group[0], group[-2], group[-1]
        equal([len(begin), len(commit), commit[1]], [21, 26, 0])
        equal(int.from_bytes(begin[17:21], 'big'), xid)
        equal(int.from_bytes(update[1:5], 'big'), oid)
        equal(chr(update[5]), 'O' if identity == 'f' else 'N')
        equal(int.from_bytes(commit[10:18], 'big'), end)
        equal(int.from_bytes(commit[2:10], 'big'), event['commit'])
        equal(begin[1:9].hex(), commit[2:10].hex())
        parsed.append(dict(event, frames=codes.decode(), relation=previous.hex(),
                           update_tuple=chr(update[5])))
    equal(index, len(frames))
    return parsed


def commit_range(sql, statement):
    start = int(sql("SELECT pg_current_wal_insert_lsn()-'0/0'"))
    end = base.commit(sql, statement)
    xid, commit = map(int, sql(f"""
        SELECT xid,start_lsn-'0/0' FROM pg_get_wal_records_info(
            '0/0'::pg_lsn+{start},pg_current_wal_flush_lsn())
        WHERE resource_manager='Transaction' AND record_type='COMMIT' AND end_lsn-'0/0'={end}
    """).split('|'))
    require(start < commit < end, 'invalid commit record')
    return dict(start=start, commit=commit, end=end, xid=xid)


def mapping_history(sql, variant, capture=None):
    """Observe the same retained WAL independently without consuming the source slot."""
    require(variant in VARIANTS, 'unknown mapping schedule')
    point = base.confirmed(sql)
    events = []
    for i, amount in enumerate((13, 17, 21)):
        ddl = None
        if i and variant == 'identity':
            identity = 'DEFAULT' if i == 1 else 'FULL'
            ddl = commit_range(sql, f'ALTER TABLE orders REPLICA IDENTITY {identity};')
        elif i and variant == 'column':
            # Reusing the name and type cannot restore the original attnum.
            ddl = commit_range(sql, f"""ALTER TABLE orders DROP COLUMN amount,
                    ADD COLUMN amount numeric(18,2) NOT NULL DEFAULT {amount - 4};
                    ALTER TABLE orders ALTER COLUMN amount DROP DEFAULT;""")
        schema = catalog(sql)
        equal(schema['identity'], 'd' if variant == 'identity' and i == 1 else 'f')
        columns = [[j, *row, True] for j, row in enumerate(COLUMNS, 1)]
        if variant == 'column':
            columns[-1][0] += i
        equal(schema['columns'], columns)
        if i:
            equal(schema['oid'], events[0]['catalog']['oid'])
        tx = commit_range(sql, f'UPDATE orders SET amount={amount} WHERE order_id=102;')
        prior = events[-1]['end'] if i else point
        if ddl:
            require(prior <= ddl['start'] < ddl['end'] <= tx['start'], 'DDL order')
        require(prior <= tx['start'], 'WAL order')
        events.append(dict(catalog=schema, ddl=ddl, **tx))
        if capture and (not i or variant == 'clean'):
            capture(tx['end'], tx['xid'])
    frames = json.loads(sql("""
        SELECT json_agg(json_build_array(xid::text::bigint,encode(data,'hex')) ORDER BY ordinality)
        FROM pg_logical_slot_peek_binary_changes('wfslot',NULL,32,
            'proto_version','1','publication_names','wfpub') WITH ORDINALITY
    """))
    parsed = check_frames(events, frames)
    equal(int(sql("""SELECT confirmed_flush_lsn-'0/0' FROM pg_replication_slots
                     WHERE slot_name='wfslot' AND NOT active""")), point)
    proof.record('ms148_retained', variant=variant, probe_point=point, transactions=parsed)
    return events, frames


HANDOFF = ('ready', 'handoff', 'seed-lost', 'seed-dropped', 'crash-x')
CASES = ('reference', *HANDOFF, *(f'{mode}-{v}' for v in VARIANTS for mode in ('reconnect', 'startup')),
         'fixed', 'nullable')
X = ("UPDATE customers SET region='South' WHERE customer_id=1;", [('C', 1)])
Y = ("UPDATE orders SET amount=25 WHERE order_id=102;", [('O', 102)])
DELETE = ("DELETE FROM orders WHERE order_id=101;", [('O', 101)])


def verify(run, actual, expected, *, cold=False):
    equal(actual.pop('view'), {'error': 'absent'})
    equal(actual.pop('lifecycle'), {'status': 'absent'})
    proof.verify_inspection(actual, expected, run.count)
    proof.record('ms148_selected', cold=cold, actual=actual)


def ready_at(message, state, child=None):
    if child is not None:
        proof.gate(child, f"ms148-source-sent {state['cut']}")
    equal(message, {'ready': state['cut']})
    proof.record('ms148_ready', cut=state['cut'])


def checkpoint(run, ask, child, expected):
    cut = expected['cut']
    proof.gate(child, f'ms148-source-cut {cut}')
    run.feedback(cut)
    verify(run, ask('continue'), expected)


def no_progress(run, seed, child=None, *, streaming=False):
    status = run.slot_status()
    equal(status['confirmed'], seed['cut'])
    equal(status['positions'], [None] * 3)
    equal(status['active'], streaming)
    if child is not None:
        require(not select.select([child.stdout, child.stderr], [], [], 0)[0], 'premature READY or feedback')
    proof.record('ms148_unconfirmed', **status)


def save_unselected(run, seed):
    no_progress(run, seed)
    inventory = run.bucket.inventory()
    equal(inventory, run.bucket.inventory_snapshot())
    require(0 < len(inventory) < 18 and sum(inventory.values()) < 3.25 * (1 << 20),
            'unselected database inventory')
    root = Path(tempfile.mkdtemp(prefix='ms148-unselected-', dir='/private/tmp'))
    objects = {}
    for i, (key, size) in enumerate(sorted(inventory.items())):
        require(key.startswith(f'ms147-v1/{run.bucket.name}/') and '..' not in key and
                re.fullmatch(r'[A-Za-z0-9._/-]+', key) and
                (not size or '/wal/' not in key and '/compacted/' not in key),
                'unexpected data in unselected database')
        status, _, data, _ = run.bucket.control_request('GET', '/' + key)
        equal([status, len(data)], [200, size])
        (root / str(i)).write_bytes(data)
        objects[key] = dict(index=i, size=size, sha256=hashlib.sha256(data).hexdigest())
    slot = json.loads(run.sql("SELECT to_jsonb(s) FROM pg_replication_slots s WHERE slot_name='wfslot'"))
    snapshot = dict(source=seed['source'], catalog=catalog(run.sql), slot=slot, status=run.slot_status(),
                    images=proof.images(run.sql), objects=objects)
    data = json.dumps(snapshot, sort_keys=True).encode()
    (root / 'diagnosis.json').write_bytes(data)
    proof.record('ms148_unselected', path=str(root), sha256=hashlib.sha256(data).hexdigest(),
                 count=len(inventory), cut=seed['cut'])


def drain_sentinel(run, files=0):
    _, drained = proof.drain_process(run, expected_files=files, expected_continuation='Low',
                                     expected_ready_tail=896, allow_prior_expiring=True)
    equal([drained['continuation'], drained['ready_tail']], ['Low', 709])
    time.sleep(1.2)


def finish(run, ask, child, y):
    deleted = run.change(y, *DELETE)
    checkpoint(run, ask, child, deleted)
    equal(deleted['sales']['rows'], [['South', 2, '3200']])
    run.observe(ask, deleted)


def distinct(run, seed, x, y):
    def skipped_x(query):
        return run.sql(f"BEGIN; UPDATE customers SET region='North' WHERE customer_id=1; {query}; ROLLBACK;")

    rows = [state['sales']['rows'] for state in (seed, x, y)]
    equal(rows, [[['North', 2, '3000'], ['South', 1, '700']], [['South', 3, '3700']], [['South', 3, '4200']]])
    wrong = base.oracle(skipped_x, y['cut'])[0]['rows']
    require(wrong != rows[2], 'skipped X was indistinguishable')
    proof.record('ms148_skipped_x', wrong=wrong, actual=rows[2])


def handoff(run, case):
    if case == 'ready':
        with run.process('init', fault='ms148-source-step') as (ask, child):
            ready = ask()
            seed = run.snapshot()
            ready_at(ready, seed, child)
            checkpoint(run, ask, child, seed)
            x = run.change(seed, *X)
            checkpoint(run, ask, child, x)
            y = run.change(x, *Y)
            checkpoint(run, ask, child, y)
            distinct(run, seed, x, y)
            finish(run, ask, child, y)
        return

    crash = case == 'crash-x'
    stalled = case in ('seed-lost', 'seed-dropped')
    lost = case == 'seed-lost'
    fault = 'ms148-source-crash' if crash else 'ms148-source-handoff'
    with run.process('init', fault=fault, kill=crash or stalled, delayed=stalled) as (ask, child):
        proof.gate(child, 'handoff-after-final-scan')
        seed = run.snapshot()
        equal(run.slot_status()['active'], False)
        x = run.change(seed, *X)
        no_progress(run, seed, child)
        print('continue', file=child.stdin, flush=True)
        proof.gate(child, 'handoff-after-stream-start')
        equal(run.slot_status()['active'], True)
        y = run.change(x, *Y)
        distinct(run, seed, x, y)
        no_progress(run, seed, child, streaming=True)
        if stalled:
            offset = len(run.bucket.mutation_events)
            run.bucket.arm('stall')
        print('continue', file=child.stdin, flush=True)
        if stalled:
            run.bucket.wait()
            if lost:
                run.bucket.release('lose')
            require(run.bucket.active() > 0 and child.poll() is None, 'missed seed PUT')
            no_progress(run, seed, child, streaming=True)
        else:
            ready_at(ask(), seed, child)
            checkpoint(run, ask, child, seed)
            if not crash:
                checkpoint(run, ask, child, x)
                checkpoint(run, ask, child, y)
                finish(run, ask, child, y)
                return
            proof.gate(child, 'after')
            run.feedback(seed['cut'])

    if stalled:
        if not lost:
            run.bucket.release('drop')
        run.drain()
        events = [e for e in run.bucket.mutation_events[offset:]
                  if e['method'] == 'PUT' and '/wal/' in e['keys'][0] and e['request_bytes']]
        equal(len(events), 1)
        event = events[0]
        key = event['keys'][0]
        equal([event['outcome'], event['status'], event['before'][key], event['after'][key]],
              ['ambiguous', 200, None, event['request_bytes']] if lost else ['not_sent', None, None, None])
        proof.record('ms148_seed_fault', selected=lost, mutation=event)
        if not lost:
            save_unselected(run, seed)
            return
        no_progress(run, seed)
    recovered = x if crash else seed
    verify(run, cold_inspection(run, base, proof), recovered, cold=True)
    equal(run.slot_status()['confirmed'], seed['cut'])
    drain_sentinel(run)
    with run.process(fault='ms148-source-step') as (ask, child):
        ready_at(ask(), recovered, child)
        checkpoint(run, ask, child, recovered)
        if lost:
            checkpoint(run, ask, child, x)
        checkpoint(run, ask, child, y)
        finish(run, ask, child, y)


def mapping(run, mode, variant):
    states = []

    def queue():
        def capture(cut, xid):
            prior = states[-1]
            states.append(run.capture(cut, prior['source'], prior['sequence'] + 1, None,
                                      prior, xid, [('O', 102)]))
        mapping_history(run.sql, variant, capture)
        equal(run.slot_status()['confirmed'], states[0]['cut'])

    startup = mode == 'startup'
    if not startup:
        with run.process('init') as (ask, _):
            ready = ask()
            seed = run.snapshot()
            ready_at(ready, seed)
            run.observe(ask, seed)
        states.append(seed)
        queue()
    guard = {'clean': None, 'identity': 'relation identity',
             'column': 'publication coverage: publication schema mismatch'}[variant]
    with run.process('init' if startup else 'resume',
                     fault='ms148-source-handoff' if startup else 'ms148-source-step',
                     error=guard) as (ask, child):
        if startup:
            proof.gate(child, 'handoff-after-final-scan')
            states.append(run.snapshot())
            equal(run.slot_status()['active'], False)
            queue()
            no_progress(run, states[0], child)
            print('continue', file=child.stdin, flush=True)
            if variant != 'column':
                proof.gate(child, 'handoff-after-stream-start')
                equal(run.slot_status()['active'], True)
                no_progress(run, states[0], child, streaming=True)
                print('continue', file=child.stdin, flush=True)
        if variant != 'column':
            ready_at(ask(), states[0], child)
            for state in states:
                checkpoint(run, ask, child, state)
            if not startup and variant == 'clean':
                equal(ask('maintain')['cut'], states[-1]['cut'])
                equal(ask('references')['inventory']['verified_suffix_files'], 0)
        if guard:
            require(select.select([child.stdout], [], [], 20)[0] and child.stdout.read(1) == '',
                    'unexpected readiness or output across incompatible mapping')
            # Inspect the diagnostic without consuming the process supervisor's error.
            # The stream-start gate cannot have run for the failed startup catalog check.
            if variant == 'column':
                diagnostic = child.stderr.buffer.peek(1)
                require(guard.encode() in diagnostic and b'HIT ' not in diagnostic, 'early replication feedback')
                proof.record('ms148_before_feedback', guard=guard)
    expected = states[0] if variant == 'column' else states[-1]
    equal(run.slot_status()['confirmed'], expected['cut'])
    proof.record('ms148_mapping_stop', guard=guard, cut=expected['cut'])
    if startup and variant == 'column':
        save_unselected(run, expected)
    else:
        if not startup:
            # An identity failure exits before close, with the single valid A in WAL.
            drain_sentinel(run, files=int(variant == 'identity'))
        verify(run, cold_inspection(run, base, proof), expected, cold=True)
        equal(run.slot_status()['confirmed'], expected['cut'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('revision')
    parser.add_argument('tree')
    parser.add_argument('binary_sha256')
    parser.add_argument('case', choices=CASES)
    parser.add_argument('--expected-daemon', default=DEFAULT_DAEMON)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    case = args.case
    profile = {'fixed': 'lifecycle', 'nullable': 'note'}.get(case, 'ms140')
    output = reference.ms145.validate_output_path(args.output)

    def interrupt(*_):
        raise InterruptedError('source fixture interrupted')

    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, interrupt)
    signal.signal(signal.SIGALRM, base.timeout)
    deadline = time.monotonic() + 480
    fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream, redirect_stdout(stream):
        reference.ms145.check_exclusion(args.expected_daemon)
        proof.record('ms148_source_start', case=case, deadline=deadline, profile=profile)
        with fixture(args.revision, args.tree, args.binary, args.binary_sha256, 5, profile,
                     expected_daemon=args.expected_daemon) as (run, _, _):
            if case == 'reference':
                proof.record('ms147_case', case='control32-0', arm='control32', pair=0,
                             format='ms147-v1', campaign='ms147', deadline=deadline)
                reference.exercise_fixture(run, base, proof, 'control32', 0)
            elif case == 'fixed':
                fixed_schema(run, base, proof, 'schema-live', capture=True)
            elif case == 'nullable':
                proof.additive(run)
            else:
                run.ms140_sql = reference.Q4_SQL
                run.ms147 = True
                seed32(run.sql)
                if case in HANDOFF:
                    handoff(run, case)
                else:
                    mapping(run, *case.split('-'))
            run.check_budget()
            equal(proof.source_pin(proof.ROOT), (args.revision, args.tree))
            equal(hashlib.sha256(args.binary.read_bytes()).hexdigest(), args.binary_sha256)
            require(not run.bucket.mutation_truncated, 'partial mutation trace')
        reference.ms145.check_exclusion(args.expected_daemon)
        require(time.monotonic() < deadline, 'fixture cleanup deadline')
        if case == 'reference':
            proof.record('ms147_case_complete', case='control32-0', arm='control32',
                         pair=0, campaign='ms147')
        proof.record('ms148_source_complete', case=case)


if __name__ == '__main__':
    main()

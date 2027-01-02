"""One disposable #873 condition-monitor demonstration on the prepared MS-149 host."""
import argparse
import hashlib
import json
from pathlib import Path
import signal
import tempfile
import time

from benchmark_native_overlap import source_commit
from native_condition_monitor import ConditionClient, observe_unit
from native_condition_transport import exchange
from native_lifecycle_fixture import fixture, replacement
from native_ms140_faults import Subscription
from native_ms140_oracle import boundary
from native_ms145_diagnostic import Q4_SQL, check_exclusion
from native_ms149_dashboard import CLEANUP_SQL, SEED, TRANSACTIONS, q4_check, verify_state, wire_totals

equal, require = replacement.base.equal, replacement.require
ROOT = Path(__file__).resolve().parents[1]


def condition_client(directory, binding, members):
    equal(members, ('sales',))
    return ConditionClient(directory, binding)


class Pulls:
    """Fixture-only authenticated transport, with no SQL or expected-row input."""

    def __init__(self, run, child, sub, *, interrupt_after=None):
        self.run, self.child, self.sub = run, child, sub
        self.interrupt_after = interrupt_after
        self.calls = 0
        self.last_error = None
        self.interrupted = False

    def __call__(self, token, remaining, max_bytes):
        if self.interrupt_after is not None and self.calls == self.interrupt_after:
            self.interrupted = True
            raise ConnectionError('simulated disconnect between complete replies')
        start = time.monotonic()
        self.run.check_budget(20)
        command = self.sub.command('pull', token=token, request=0)
        left = remaining - (time.monotonic() - start)
        if left <= 0:
            raise TimeoutError('fixture pull budget exhausted')
        value, sent, received = exchange(self.child, command, left, max_bytes)
        self.calls += 1
        replacement.record('ms140_wire', sent=sent, received=received, worker=self.run.workers)
        self.run.check_budget()
        if type(value) is dict:
            self.last_error = value.get('error')
        return value


def observe(run, child, sub, *, start=None, interrupt_after=None):
    transport = Pulls(run, child, sub, interrupt_after=interrupt_after)
    result = observe_unit(sub.client, transport, sub.token if start is None else start)
    if result.ack_token is not None:
        sub.applied_token = sub.token = result.ack_token
    return result, transport


def verify_unit(sub, result, state, expected, counts, baseline, *, snapshot=False):
    # Only after receipt/apply. The application path never receives the oracle.
    require(result.ack_token is not None, 'condition unit was not committed')
    actual = verify_state(state, expected, 'condition live')
    require(sub.client.bag('sales') == actual, 'complete client bag differs from SQL')
    equal(sub.client.position, boundary(state)[:2])
    equal(sub.client.db.execute('SELECT sequence, cut, xid, snapshot FROM metadata WHERE id=1').fetchone(),
          (*boundary(state), int(snapshot)))
    report = result.report
    equal(report['sales'], [list(row) + [weight] for row, weight in sorted(actual.items())])
    equal(report['position'], dict(zip(('sequence', 'cut'), boundary(state)[:2])))
    equal((report['condition'], report['openings'], report['resolutions']), counts)
    equal((report['coverage'], report['before_baseline'], report['freshness']),
          ('COMPLETE_THROUGH_CUT', 'UNKNOWN', 'COMMITTED_CUT_ONLY'))
    equal(report['baseline'], dict(zip(('sequence', 'cut'), boundary(baseline)[:2])))
    if snapshot:
        equal(report['baseline'], report['position'])
    print(json.dumps(report, sort_keys=True), flush=True)


def verify_unknown(result):
    require(result.ack_token is None, 'unproven coverage produced a receipt')
    equal((result.report['coverage'], result.report['freshness']),
          ('UNKNOWN', 'UNAVAILABLE'))
    require(not {'sales', 'condition', 'openings', 'resolutions'} & result.report.keys(),
            'unproven coverage exposed an old result')
    print(json.dumps(result.report, sort_keys=True), flush=True)


def exercise(run, proof, directory):
    started = time.monotonic()
    run.ms140_sql = Q4_SQL
    run.ms147 = True
    equal(run.sql('SHOW server_version_num'), '180007')
    source_commit(run.sql, CLEANUP_SQL)
    cleaned = run.sql("""
        SELECT json_build_object(
          'customers', (SELECT coalesce(json_agg(json_build_array(customer_id,region)
                             ORDER BY customer_id),'[]') FROM customers),
          'orders', (SELECT coalesce(json_agg(json_build_array(order_id,customer_id,(amount*100)::bigint)
                          ORDER BY order_id),'[]') FROM orders))
    """)
    equal(json.loads(cleaned), {'customers': [[1, 'North']], 'orders': [[101, 1, 1000]]})
    slot = directory / 'slot-0'
    slot.mkdir(mode=0o700)
    sub = Subscription(0, run.ms140_credentials[0], slot, proof, client_factory=condition_client)
    try:
        with run.process('init') as (ask, child):
            ready = ask()
            seed = run.snapshot()
            equal(ready, {'ready': seed['cut']})
            run.observe(ask, seed)
            q4_check(seed, proof)
            equal(ask('grant 0 1 1'), {'status': 'granted', 'revision': 1})
            sub.register(ask)
            registered = time.monotonic()
            result, _ = observe(run, child, sub)
            verify_unit(sub, result, seed, SEED, ('CLEAR', 0, 0), seed, snapshot=True)
            sub.ack(ask)
            states = [seed]
            for index, (_, statement, keys, expected) in enumerate(TRANSACTIONS[:3], start=1):
                state = run.change(states[-1], statement, keys)
                run.observe(ask, state)
                q4_check(state, proof)
                counts = ('OPEN', 1, 0) if index == 1 else ('CLEAR', 1, 1)
                start = sub.token
                if index == 1:
                    previous_position, previous_bag = sub.client.position, sub.client.bag('sales')
                    partial, transport = observe(run, child, sub, interrupt_after=2)
                    require(transport.interrupted and transport.calls == 2,
                            'planned disconnect was not at a partial unit')
                    verify_unknown(partial)
                    equal(sub.client.position, previous_position)
                    require(sub.client.bag('sales') == previous_bag and sub.client.cursor == start,
                            'partial unit changed committed image or cursor')
                    sub.reopen()
                result, _ = observe(run, child, sub, start=start)
                verify_unit(sub, result, state, expected, counts, seed)
                if index == 1:
                    # Reopen after local commit but before Ack; replay the same unit.
                    sub.reopen()
                    replay, _ = observe(run, child, sub, start=start)
                    verify_unit(sub, replay, state, expected, counts, seed)
                    equal(replay.report, result.report)
                    require(replay.ack_token == result.ack_token, 'replay changed signed receipt')
                    # Deliberately withhold the complete Ack response from the client.
                    lost_reply = sub.command('ack', token=sub.applied_token)
                    equal(ask(lost_reply), {'status': 'acked'})
                    sub.reopen()
                    require(sub.command('ack', token=sub.applied_token) == lost_reply,
                            'lost Ack retry did not preserve exact request')
                    proof.record('condition_same_grant_replay', cut=state['cut'],
                                 partial_rollback=True, simulated_ack_reply_loss=True)
                sub.ack(ask)
                require(sub.ack_token == sub.applied_token, 'unsettled receipt')
                states.append(state)
            # Read only the seed, resolved endpoint and next clear endpoint.
            # The independent oracle confirms those reads cannot observe the
            # earlier opening; complete delivery reported one opening/resolution.
            require(all(not any(row[0] == 'West' and int(row[2]) > 2900
                                for row in state['sales']['rows'])
                        for state in (states[0], states[2], states[3])),
                    'sampled endpoints are not all clear')
            proof.record('condition_endpoint_discriminator', sampled_openings=0,
                         complete_openings=1, complete_resolutions=1)
            old = states[-1]
        require(run.last_drain_reconciled and not run.bucket.active(), 'old writer did not drain')
        require(not run.bucket.pending_puts and not run.bucket.unresolved_puts,
                'old writer mutation finality uncertain')
        slot_status = run.slot_status()
        equal((slot_status['active'], slot_status['confirmed']), (False, old['cut']))
        proof.record('condition_writer_excluded', cut=old['cut'])
        with run.process() as (ask, child):
            equal(ask(), {'ready': old['cut']})
            run.observe(ask, old)
            denied, transport = observe(run, child, sub)
            equal(transport.last_error, 'RS_CURSOR_EXPIRED')
            verify_unknown(denied)
            # Two distinguishing committed cuts while there is no active grant.
            gap_open = run.change(old, 'INSERT INTO orders VALUES (103,1,20);', [('O', 103)])
            run.observe(ask, gap_open)
            verify_state(gap_open, ('West', 2, 3850), 'gap open')
            gap_clear = run.change(gap_open, 'UPDATE orders SET amount=5 WHERE order_id=103;', [('O', 103)])
            run.observe(ask, gap_clear)
            verify_state(gap_clear, ('West', 2, 2350), 'gap clear')
            # The old image must remain unavailable despite a clear endpoint.
            still_unknown, transport = observe(run, child, sub)
            verify_unknown(still_unknown)
            equal(transport.calls, 0)
            time.sleep(max(0, registered + 5.1 - time.monotonic()))
            old_generation, old_binding = sub.generation, sub.binding
            sub.register(ask)
            require(sub.binding != old_binding and sub.generation == old_generation + 1,
                    'reacquisition reused old binding or generation')
            result, _ = observe(run, child, sub)
            verify_unit(sub, result, gap_clear, ('West', 2, 2350), ('CLEAR', 0, 0), gap_clear, snapshot=True)
            sub.ack(ask)
            proof.record('condition_rebaseline', cut=gap_clear['cut'],
                         before_baseline='UNKNOWN', gap_cuts=[gap_open['cut'], gap_clear['cut']])
            final = run.change(gap_clear, 'UPDATE orders SET amount=15 WHERE order_id=103;', [('O', 103)])
            run.observe(ask, final)
            q4_check(final, proof)
            result, _ = observe(run, child, sub)
            verify_unit(sub, result, final, ('West', 2, 3350), ('OPEN', 1, 0), gap_clear)
            sub.ack(ask)
        run.drop(final['cut'])
        run.check_budget()
        stats = run.bucket.stats()
        proof.record('condition_live_complete', exact_source_states=7, final_cut=final['cut'],
                     elapsed_seconds=time.monotonic() - started,
                     silo_requests=stats['requests'], peak_objects=stats['peak_count'],
                     peak_bytes=stats['peak_bytes'], wire=wire_totals(stats))
    finally:
        sub.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    args = parser.parse_args()
    started = time.monotonic()
    check_exclusion()
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    revision, tree = replacement.source_pin(ROOT)
    signal.signal(signal.SIGALRM, replacement.base.timeout)
    with fixture(revision, tree, binary, digest, 5, 'ms140', profile='ms148-extended') as resources:
        run, _, proof = resources
        with tempfile.TemporaryDirectory(dir='/private/tmp') as scratch:
            exercise(run, proof, Path(scratch))
    print(f'Condition monitor fixture completed in {time.monotonic() - started:.3f}s; '
          'disposable cleanup verified.', flush=True)


if __name__ == '__main__':
    main()

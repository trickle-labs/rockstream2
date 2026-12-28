"""MS-147 cold acknowledgements and immutable reacquisition on PostgreSQL/Silo."""
import argparse
import hashlib
from pathlib import Path
import signal
import tempfile
import time

from native_lifecycle_fixture import base, fixture, replacement
from native_ms140_costs import active_metadata
from native_ms140_faults import Subscription
from native_ms145_diagnostic import KEYS_AB, Q4_SQL, TX_A, TX_B, check_exclusion
from native_ms147_diagnostic import seed_unmatched_customers_sql

equal, require = base.equal, replacement.require


def ledger(ask, state):
    view = ask('ledger')
    equal((view['cut'], view['ledger']['data']['rows']), (state['cut'], 1024))
    equal(view['data_admission'], 'available')
    return view['ledger']


def acquire(client, ask, state):
    old_generation, old_binding, old_token = client.generation, client.binding, client.token
    before = ledger(ask, state)
    started = time.monotonic()
    client.register(ask)
    require(client.binding != old_binding, 'reacquisition reused binding')
    if old_generation:
        equal(ask(client.command('pull', token=old_token, request=0, generation=old_generation)),
              {'error': 'invalid identity'})
        equal(ask(client.command('pull', token=old_token, request=0)),
              {'error': 'invalid frame'})
    client.unit(ask, state, snapshot=True)
    client.ack(ask)
    after = ledger(ask, state)
    equal((before['epoch'], before['remaining'] - after['remaining']), (after['epoch'], 2))
    replacement.record('fresh_snapshot', cut=state['cut'], generation=client.generation,
                       epoch=after['epoch'], control_debit=2)
    return started


def settle(run, ask, state):
    equal(ask('maintain')['cut'], state['cut'])
    for _ in range(9):
        time.sleep(0.5)
        equal(ask('collect')['cut'], state['cut'])
        refs = ask('references')
        required = replacement.reference_keys(run, refs) | active_metadata(run, refs)
        current = run.bucket.inventory()
        cutoff = replacement.gc_cutoff_ms(refs['gc'], time.time_ns() // 1_000_000)
        eligible = {key for key in current.keys() - required if '/compacted/' in key
                    and (cutoff is None or replacement.ulid_timestamp_ms(Path(key).stem) < cutoff)}
        attempted = {key for event in run.bucket.mutation_events
                     if event['method'] in ('MULTI_DELETE', 'DELETE') for key in event['keys']}
        pending = attempted & current.keys()
        if not (eligible or pending):
            break
    require(required <= current.keys(), 'lost selected dependencies')
    require(not eligible and not pending, 'eligible or pending deletion debt')
    size = sum(current.values())
    require(len(current) <= 64 and size <= 8 << 20, 'settlement inventory')
    remaining = ledger(ask, state)['remaining']
    require(remaining <= refs['verified_remaining'] <= 8192, 'unfunded selected versions')
    replacement.record('grant_settlement', cut=state['cut'], objects=len(current), bytes=size,
                       eligible=len(eligible), pending=len(pending), remaining=remaining,
                       verified=refs['verified_remaining'])
    return remaining, refs


def exercise(run, proof, directory, legacy):
    run.ms140_sql = Q4_SQL
    run.ms147 = True
    equal(run.sql('SHOW server_version_num'), '180007')
    run.sql(seed_unmatched_customers_sql(1019))
    client = Subscription(0, run.ms140_credentials[0], directory / 'queued', proof)
    lost = Subscription(1, run.ms140_credentials[1], directory / 'lost', proof)
    for sub in (client, lost):
        sub.directory.mkdir()
    candidate = run.binary
    try:
        if legacy is not None:
            run.binary = legacy
        with run.process('init', fault='manual', kill=True) as (ask, _):
            ready = ask()
            seed = run.snapshot()
            equal(ready, {'ready': seed['cut']})
            run.observe(ask, seed)
            issued = time.monotonic()
            for sub in (client, lost):
                equal(ask(f'grant {sub.slot} 1 1')['status'], 'granted')
                sub.register(ask)
                sub.unit(ask, seed, snapshot=True)
                if sub is lost:
                    lost_reply = sub.command('ack', token=sub.applied_token)
                    equal(ask(lost_reply), {'status': 'acked'})
                else:
                    sub.ack(ask)
            if legacy is not None:
                equal(client.mutate(ask, 'renew'), {'status': 'renewed'})
                equal(ask('grant 2 1 1')['status'], 'granted')
                lost_register = Subscription(2, run.ms140_credentials[2], directory, proof).command('register')
                equal(ask(lost_register)['status'], 'registered')
            pin = ask('protect 1')
            equal(pin['cut'], seed['cut'])
            epoch = ledger(ask, seed)['epoch']
            equal(ask(f"build 1 0 {seed['cut']}")['status'], 'pending')
            a = run.change(seed, TX_A, KEYS_AB)
            run.observe(ask, a)
            client.unit(ask, a)
            equal(client.mutate(ask, 'ack', token=client.applied_token), {'status': 'pending'})
            b = run.change(a, TX_B, KEYS_AB)
            run.observe(ask, b)
            c = run.change(b, TX_A, KEYS_AB)
            run.observe(ask, c)
            equal(ask('status')['status'], 'pending')
        require(run.last_drain_reconciled and not run.bucket.active(), 'worker I/O not settled')
        run.binary = candidate

        d = run.change(c, TX_B, KEYS_AB)
        with run.process(fault='manual') as (ask, _):
            equal(ask(), {'ready': c['cut']})
            # D is already committed. Give ordinary source polling a turn
            # before the client retries its protected acknowledgement.
            time.sleep(0.25)
            equal(ask('stats')['cut'], c['cut'])
            equal(client.pull(ask)['error'], 'RS_CURSOR_EXPIRED')
            equal(ask('protected 1'), pin)
            equal(ask(lost_reply), {'status': 'acked'})
            if legacy is not None:
                outcome = ask(lost_register)
                equal((outcome['error'], outcome['generation'], outcome['request']),
                      ('RS_CURSOR_EXPIRED', 1, 1))
            client.ack(ask)
            run.observe(ask, d)
            require(ledger(ask, d)['epoch'] > epoch, 'writer incarnation did not advance')
            proof.record('cold_ack', applied=a['cut'], recovered=c['cut'], continued=d['cut'])
            time.sleep(max(0, issued + 5.1 - time.monotonic()))
            issued = acquire(client, ask, d)
            time.sleep(max(0, issued + 60.1 - time.monotonic()))
            equal(client.pull(ask)['error'], 'RS_CURSOR_EXPIRED')
            equal(ask(client.command('renew')), {'error': 'renew unsupported'})
            before, refs = settle(run, ask, d)
            epoch = ledger(ask, d)['epoch']
        require(run.last_drain_reconciled and not run.bucket.active(), 'worker I/O not settled')

        bucket = run.bucket
        require(not bucket.pending_puts and not bucket.unresolved_puts, 'worker mutation finality')
        slot = run.slot_status()
        equal((slot['active'], slot['confirmed']), (False, d['cut']))
        recovery = refs['recovery']
        proof.record('grant_reopen_plan', epoch=epoch, recovery=recovery,
                     suffix=refs['inventory']['verified_suffix_files'])
        if recovery['continuation'] == 'High' or recovery['ready_tail'] == 896:
            replacement.drain_process(
                run, expected_files=refs['inventory']['verified_suffix_files'],
                expected_continuation=recovery['continuation'], expected_ready_tail=recovery['ready_tail'],
                expected_refs=refs, expected_verified_epoch=epoch, allow_prior_expiring=True)
        time.sleep(1.2)
        with run.process() as (ask, _):
            equal(ask(), {'ready': d['cut']})
            run.observe(ask, d)
            after = ledger(ask, d)
            require(after['epoch'] > epoch and after['remaining'] >= before, 'verified reopen')
            equal(client.pull(ask)['error'], 'RS_CURSOR_EXPIRED')
            acquire(client, ask, d)
            e = run.change(d, TX_A, KEYS_AB)
            f = run.change(e, TX_B, KEYS_AB)
            run.observe(ask, f)
            for state in (e, f):
                client.unit(ask, state)
                client.ack(ask)
            equal(client.pull(ask), {'status': 'current'})
        run.drop(f['cut'])
        run.check_budget()
    finally:
        client.close()
        lost.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('--legacy-binary', type=Path)
    args = parser.parse_args()
    check_exclusion()
    signal.signal(signal.SIGALRM, base.timeout)
    binary = args.binary.resolve(strict=True)
    legacy = None if args.legacy_binary is None else args.legacy_binary.resolve(strict=True)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    if legacy is not None:
        replacement.record('legacy_binary', sha256=hashlib.sha256(legacy.read_bytes()).hexdigest())
    with fixture(*replacement.source_pin(replacement.ROOT), binary, digest, 5, 'ms140',
                 profile='ms148-extended') as resources:
        run, _, proof = resources
        with tempfile.TemporaryDirectory(dir='/private/tmp') as directory:
            exercise(run, proof, Path(directory), legacy)


if __name__ == '__main__':
    main()

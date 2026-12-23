"""Bounded MS-140 application exercises on the exclusive MS-120 fixture."""
import argparse
import hashlib
import json
import signal
import time
from pathlib import Path

from native_lifecycle_fixture import fixture
import native_lifecycle_costs
from native_ms140_client import Client
from native_ms140_oracle import boundary, sales


class Subscription:
    def __init__(self, principal, credential, record):
        self.record = record
        self.credential = credential
        self.principal = principal
        self.generation = 0
        self.request = 0
        self.client = None
        self.token = None

    def mutate(self, ask, operation, token=None):
        request = self.request + 1
        command = f'app {self.principal} {self.credential} {self.generation} {request} {operation}'
        start = time.monotonic_ns()
        result = ask(command + (f' {token}' if token is not None else ''))
        self.record('ms140_control', slot=self.principal, operation=operation,
                    request=request, latency_ns=time.monotonic_ns() - start,
                    success=result.get('status') in ('registered', 'acked', 'cancelled', 'renewed'))
        if 'error' not in result and result.get('status') != 'pending':
            self.request = request
        return result

    def register(self, ask):
        result = self.mutate(ask, 'register')
        if (type(result) is not dict or set(result) != {'status', 'generation', 'token', 'binding'}
                or result['status'] != 'registered' or result['generation'] != self.generation + 1
                or any(type(result[k]) is not str or not result[k] for k in ('token', 'binding'))):
            raise AssertionError('registration failed')
        self.generation = result['generation']
        self.token = result['token']
        self.client = Client(result['binding'])

    def pull(self, ask, token):
        start = time.monotonic_ns()
        frame = ask(f'app {self.principal} {self.credential} {self.generation} 0 pull {token}')
        self.record('ms140_pull', slot=self.principal, latency_ns=time.monotonic_ns()-start,
                    encoded_json_bytes=len(json.dumps(frame, separators=(',', ':')).encode()))
        return frame

    def apply(self, token, state):
        replay = self.client.boundary == boundary(state)
        self.client.commit(token, sales(state))
        self.record('ms140_applied', slot=self.principal, boundary=self.client.boundary,
                    duplicate=replay, rows=[[*row, weight] for row, weight in sorted(self.client.bag.items())])
        self.token = token

    def unit(self, ask, state, snapshot=False, stop_after=None):
        token = self.token
        encoded_bytes = 0
        duplicate = self.client.boundary == boundary(state)
        for index in range(10):
            value = self.pull(ask, token)
            encoded_bytes += len(json.dumps(value, separators=(',', ':')).encode())
            end = self.client.frame(value, boundary(state), snapshot)
            if value['kind'] == 'rows':
                # The W5 workload fits one page. Check even the page discarded on loss.
                old = {} if snapshot else (self.client.previous if self.client.boundary == boundary(state)
                                            else self.client.bag)
                current = sales(state)
                expected = [[*row, current.get(row, 0)-old.get(row, 0)]
                            for row in sorted(current.keys() | old.keys()) if current.get(row) != old.get(row)]
                if index != 1 or value['rows'] != expected:
                    raise AssertionError('signed page differs from independent sales changes')
                self.record('ms140_signed_page', slot=self.principal, boundary=boundary(state),
                            rows=value['rows'], interrupted=index == stop_after)
            token = value['token']
            if index == stop_after:
                return token
            if end is not None:
                self.apply(end, state)
                self.record('ms140_unit_bytes', slot=self.principal, boundary=boundary(state),
                            encoded_json_bytes=encoded_bytes, duplicate=duplicate, snapshot=snapshot)
                return end
        raise AssertionError('frame limit exceeded')

    def ack(self, ask):
        if self.mutate(ask, 'ack', self.token) != {'status': 'acked'}:
            raise AssertionError('acknowledgement failed')


def error(value, code=None):
    if (type(value) is not dict or (set(value) != {'error'} and not
            (value.get('error') == 'RS_CURSOR_EXPIRED' and set(value) ==
             {'error', 'sqlstate', 'last', 'earliest', 'resnapshot'}))
            or type(value['error']) is not str or not value['error']
            or (code is not None and value['error'] != code)):
        raise AssertionError('expected explicit delivery error')


def exercise(run, base, proof):
    equal, require, record = base.equal, proof.require, proof.record
    slow, fast, revoked = (Subscription(i, run.ms140_credentials[i], record) for i in range(3))
    a = ("UPDATE customers SET region='South' WHERE customer_id=1;"
         "UPDATE orders SET amount=25 WHERE order_id=102;"
         "INSERT INTO orders VALUES (104,2,4); DELETE FROM orders WHERE order_id=103;")
    b = base.B + 'INSERT INTO orders VALUES (103,2,7);'
    keys = [('C', 1), ('O', 102), ('O', 104), ('O', 103)]

    def change(ask, prior, sql, keys):
        state = run.change(prior, sql, keys)
        run.observe(ask, state)
        sales(state)
        return state

    with run.process('init', fault='manual', kill=True) as (ask, _):
        ready = ask()
        s = run.snapshot()
        equal(ready, {'ready': s['cut']})
        run.bucket.marker = f'"delivery_sequence":{s["sequence"] + 1},'.encode()
        run.observe(ask, s)
        equal(ask(f"build 1 0 {s['cut']}")['status'], 'pending')
        equal(ask('verify 1')['status'], 'verified')
        equal(ask(f"activate 1 {s['cut']}")['status'], 'active')
        sales(s)
        registration_ms = time.time_ns() // 1_000_000
        started = time.monotonic_ns()
        for client in (slow, fast, revoked):
            equal(ask(f'grant {client.principal} 1 1'), {'status': 'granted', 'revision': 1})
            client.register(ask)
        equal(ask('grant 2 2 0'), {'status': 'granted', 'revision': 2})
        error(revoked.pull(ask, revoked.token))
        error(fast.pull(ask, slow.token))
        error(ask(f'app 0 {slow.credential} 2 0 pull {slow.token}'))
        forged = slow.token[:-1] + ('A' if slow.token[-1] != 'A' else 'B')
        error(slow.pull(ask, forged))
        wrong_tag = slow.token[:-1] + ('1' if slow.token[-1] == '0' else '0')
        error(slow.pull(ask, wrong_tag))
        record('ms140_invalid_tag_rejected')
        begin = slow.pull(ask, slow.token)
        slow.client.frame(begin, boundary(s), True)
        first = change(ask, s, a, keys)
        token = begin['token']
        for _ in range(9):
            value = slow.pull(ask, token)
            end = slow.client.frame(value, boundary(s), True)
            token = value['token']
            if end is not None:
                slow.apply(end, s)
                break
        else:
            raise AssertionError('snapshot frame limit exceeded')
        slow.ack(ask)
        fast.unit(ask, s, True)
        fast.ack(ask)
        partial = slow.unit(ask, first, stop_after=1)
        error(slow.mutate(ask, 'ack', partial))
        record('ms140_partial', boundary=boundary(first), previous=slow.client.boundary,
               partial_ack_rejected=True, revoked_denied=True, wrong_scope_denied=True, tamper_denied=True)
        fast.unit(ask, first)
        fast.ack(ask)
        middle = change(ask, first, b, keys)
        fast.unit(ask, middle)
        fast.ack(ask)
        require(sales(s) == sales(middle), 'B did not restore snapshot')
    record('ms140_worker_lost', slow=slow.client.boundary, fast=fast.client.boundary)
    slow.client.discard()
    cold = time.monotonic_ns()
    with run.worker('inspect-stale') as child:
        observed = json.loads(base.line(child.stdout))
        equal(child.wait(timeout=20), 0)
        equal(child.stdout.read(1), '')
    require(time.monotonic_ns()-cold <= 20_000_000_000, 'cold inspection deadline')
    run.drain()
    value = observed.pop('view')
    lifecycle = observed.pop('lifecycle')
    proof.verify_inspection(observed, middle, run.count)
    equal(lifecycle['status'], 'active')
    from native_ms130_oracle import snapshot, verify_view
    verify_view(value, query=1, generation=1, plan='scan', cut=middle['cut'],
                sequence=middle['sequence'], bag=snapshot(run.sql, 1))
    record('ms140_cold', elapsed_ns=time.monotonic_ns()-cold, view=value, lifecycle=lifecycle,
           inspection=observed)
    proof.drain_process(run, expected_files=0, expected_continuation='Low',
                        expected_ready_tail=896, allow_prior_expiring=True)
    # Keep the predecessor fixture's minimum age interval after offline drain.
    time.sleep(1.2)
    with run.process(fault='manual') as (ask, _):
        equal(ask(), {'ready': middle['cut']})
        run.observe(ask, middle)
        last = change(ask, middle, a, keys)
        require(sales(first) == sales(last) and first['cut'] != last['cut'], 'A/C identity')
        for point in (first, middle, last):
            slow.unit(ask, point)
            slow.ack(ask)
        fast.unit(ask, last)
        fast.ack(ask)
        for index, (sql, changed_keys) in enumerate((
                ('INSERT INTO orders VALUES (105,9,7);', [('O', 105)]),
                *((f'UPDATE orders SET amount={amount} WHERE order_id=102;', [('O', 102)])
                  for amount in (26, 27, 28)))):
            prior = last
            last = change(ask, last, sql, changed_keys)
            if index == 0:
                first_after_c = last
            if index == 3:
                break
            previous_token = fast.token
            fast.unit(ask, last)
            if sales(last) == sales(prior):
                fast.token = previous_token
                fast.unit(ask, last)
            fast.ack(ask)
            if index == 2:
                # Lag three still protects the exact successor of C.
                slow.unit(ask, first_after_c, stop_after=0)
                slow.client.discard()
                record('ms140_protected', slot=0, lag=3, successor=boundary(first_after_c))
        error(slow.pull(ask, slow.token), 'RS_CURSOR_EXPIRED')
        elapsed_ms = time.time_ns() // 1_000_000 - registration_ms
        require(0 <= elapsed_ms < 60_000 and time.monotonic_ns()-started < 60_000_000_000,
                'age expiry could mask lag refusal')
        record('ms140_expired', slot=0, elapsed_ms=elapsed_ms, last=slow.client.boundary, current=boundary(last))
        before = run.bucket.inventory()
        native_lifecycle_costs.settle(run, ask, proof, 1, before)
        refs = ask('references')
        inventory = run.bucket.inventory()
        proof.check_id_highwater_sample(refs)
        require(proof.reference_keys(run, refs) <= inventory.keys(), 'protected objects missing')
        runs = {item['id'] for item in refs['head']['compacted']}
        completed = {job['destination'] for job in refs['gc']['compactions']
                     if job['status'] == 'Completed' and job['destination'] is not None}
        require(bool(runs & completed), 'no completed compaction in selected references')
        record('ms140_compaction', runs=sorted(runs), completed=sorted(completed),
               highwaters=refs['highwaters'], required=sorted(proof.reference_keys(run, refs)),
               inventory=inventory)
    # Reopen from the settled store before any reader can release the final pair.
    time.sleep(1.2)
    with run.process(fault='manual') as (ask, _):
        equal(ask(), {'ready': last['cut']})
        run.observe(ask, last)
        error(slow.pull(ask, slow.token), 'RS_CURSOR_EXPIRED')
        fast.unit(ask, last)
        record('ms140_cold_survivor', boundary=fast.client.boundary)
        fast.ack(ask)
        equal(fast.mutate(ask, 'cancel'), {'status': 'cancelled'})
        equal(ask(f"build 2 1 {last['cut']}")['status'], 'pending')
        equal(ask('verify 2')['status'], 'verified')
        equal(ask(f"activate 2 {last['cut']}")['status'], 'active')
        value = ask('view')
        verify_view(value, query=1, generation=2, plan='indexed', cut=last['cut'],
                    sequence=last['sequence'], bag=snapshot(run.sql, 1))
        record('ms140_after_settlement', view=value)
    inventory = run.bucket.inventory()
    puts = run.bucket.marker_puts
    matching = {key for key, found, status in puts if found and status is not None and 200 <= status < 300}
    require(matching, 'named obsolete version was not observed in a PUT')
    latest = {}
    for key, found, status in puts:
        require(status is not None, 'ambiguous PUT in version trace')
        if 200 <= status < 300:
            latest[key] = found
    remaining = {key for key, found in latest.items() if found and key in inventory}
    require(matching - inventory.keys(), 'no named version object disappeared')
    require(not remaining, 'named obsolete version objects remain after shutdown')
    record('ms140_obsolete', sequence=first['sequence'], puts=puts,
           inventory=inventory, objects=len(matching), remaining=0)


def schedule(campaign):
    """One reviewed schedule. Fresh installation per point."""
    if campaign == 'predecessors':
        import runpy
        import native_lifecycle_faults as faults
        import native_ms140_cdc as cdc
        replay = runpy.run_path(str(Path(__file__).with_name('check-native-lifecycle.py')))['exercise']

        def prior(run, base, proof):
            replay(run, base, proof, verify_settlement=True)

        return [('w5-0', prior, ()), ('w5-5', prior, ()),
                ('publication', cdc.rejected_input, ('publication',)),
                ('cancel-durable', faults.exercise, ('cancel-durable', 1))]
    if campaign == 'application':
        import native_ms140_w19 as group
        import native_ms140_cdc as cdc
        return [('sales', exercise, ()), ('w19', group.exercise, ())] + [
            (case, cdc.exercise, (case,)) for case in cdc.CASES]
    if campaign == 'limits':
        import native_ms140_cdc as cdc
        return [(case, cdc.exercise_limits, (case,)) for case in cdc.LIMIT_CASES]
    if campaign == 'combined':
        import native_ms140_combined as combined
        return [(f'{history}-{"lose" if committed else "drop"}', combined.exercise, (history, committed))
                for history in ('A', 'B') for committed in (False, True)]
    if campaign == 'sql':
        import native_ms140_sql as matrix
        return [(f'{"direct" if direct else "cdc"}-{q}', matrix.exercise, (q, direct))
                for q in range(1, 11) for direct in (False, True)]
    if campaign == 'paired':
        import runpy
        from native_ms130_oracle import SQL
        replay = runpy.run_path(str(Path(__file__).with_name('check-native-ms130.py')))['exercise']

        def paired(run, base, proof, query, history):
            run.ms140_sql = SQL[query - 1]
            replay(run, base, proof, query, history)

        return [(f'{q}-{history}', paired, (q, history))
                for q in range(1, 8) for history in ('present', 'absent')]
    if campaign == 'faults':
        import native_ms140_faults as faults
        return [(case, faults.exercise, (case,)) for case in faults.CASES]
    if campaign == 'transitions':
        import native_ms140_transitions as transitions
        return [(case, transitions.exercise, (case,)) for case in transitions.CASES]
    if campaign == 'lineage':
        import native_ms140_lineage as lineage
        return lineage.schedule(Subscription)
    if campaign == 'direct':
        import native_ms140_direct_proof as direct
        return [(case, direct.exercise, (case,)) for case in direct.CASES]
    if campaign == 'reclaim':
        import native_ms140_reclaim as reclaim
        return [(case, reclaim.exercise, (case,)) for case in reclaim.CASES]
    if campaign == 'economics':
        import native_ms140_costs as costs
        return [(f'{arm}-{rep}', costs.exercise, (arm,)) for arm, rep in costs.schedule()]
    raise ValueError('unrecognized campaign')


def check_exclusion():
    import socket
    from native_lifecycle_fixture import lock_fixture, local_endpoint, check_daemon, ids
    with lock_fixture(), local_endpoint(), socket.socket() as owner:
        check_daemon()
        if ids('container') or ids('network'):
            raise RuntimeError('unreconciled fixture')
        owner.bind(('127.0.0.1', 45483))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--binary-sha256', required=True)
    parser.add_argument('--source-revision', required=True)
    parser.add_argument('--source-tree-sha256', required=True)
    parser.add_argument('--campaign', choices=('predecessors', 'application', 'limits', 'sql', 'economics', 'combined', 'faults', 'transitions', 'paired', 'direct', 'reclaim', 'lineage'), required=True)
    args = parser.parse_args()
    campaign_deadline = time.monotonic() + 45 * 60
    if time.monotonic() + 675 >= campaign_deadline:
        raise RuntimeError('campaign admission deadline')
    def interrupted(_signum, _frame):
        raise InterruptedError('campaign interrupted')
    for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
        signal.signal(sig, interrupted)
    check_exclusion()
    for case, execute, params in schedule(args.campaign):
        if time.monotonic() + 675 >= campaign_deadline:
            raise RuntimeError('campaign admission deadline')
        predecessor = args.campaign == 'predecessors' and case in ('w5-0', 'w5-5')
        with fixture(args.source_revision, args.source_tree_sha256, args.binary,
                     args.binary_sha256, 0 if predecessor and case == 'w5-0' else 5,
                     'lifecycle' if predecessor else 'ms140', predecessor=predecessor) as resources:
            run, base, proof = resources
            signal.signal(signal.SIGALRM, base.timeout)
            proof.record('ms140_case', case=case, campaign=args.campaign, deadline=campaign_deadline)
            execute(run, base, proof, *params)
            if (proof.source_pin(proof.ROOT) != (args.source_revision, args.source_tree_sha256)
                    or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.binary_sha256
                    or run.bucket.mutation_truncated or time.monotonic() >= campaign_deadline):
                raise RuntimeError('campaign identity, trace coverage or deadline changed')
        check_exclusion()
        proof.require(time.monotonic() < campaign_deadline, 'cleanup exceeded deadline')
        proof.record('ms140_case_complete', case=case, campaign=args.campaign)

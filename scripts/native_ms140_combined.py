"""One bounded MS-140 recovery across a pinned W1-G view and its subscription."""
import json
import select
import tempfile
import time
from pathlib import Path

from native_ms140_app import Client
from native_ms140_oracle import boundary, sales
from native_ms140_w19 import Subscription as GroupSubscription

W1_SQL = (Path(__file__).resolve().parents[1] / 'fixtures/w1g/query.sql').read_text().strip()
MEMBERS = ('view',)
HISTORIES = {
    'A': ("UPDATE customers SET region='South' WHERE customer_id=1;"
          "UPDATE orders SET amount=25 WHERE order_id=102;"
          "INSERT INTO orders VALUES (104,2,4); DELETE FROM orders WHERE order_id=103;"),
    'B': ("UPDATE customers SET region='South' WHERE customer_id=1;"
          "UPDATE orders SET amount=4 WHERE order_id=102;"
          "INSERT INTO orders VALUES (104,2,25); DELETE FROM orders WHERE order_id=103;"),
}
MOVE = "UPDATE customers SET region='North' WHERE customer_id=1;"
RETRACT_101 = 'DELETE FROM orders WHERE order_id=101;'
AFTER_RETRACT = {
    'A': {('North', 1, '2500'): 1, ('South', 1, '400'): 1},
    'B': {('North', 1, '400'): 1, ('South', 1, '2500'): 1},
}


class ViewSubscription(GroupSubscription):
    """Keep W19's authenticated control flow, using the one-member app client."""

    def register(self, ask):
        value = self.call(ask, 'register', mutation=True)
        if (type(value) is not dict or set(value) != {'status', 'generation', 'token', 'binding'}
                or value['status'] != 'registered' or type(value['generation']) is not int
                or value['generation'] != self.generation + 1
                or any(type(value[key]) is not str or not value[key] for key in ('token', 'binding'))):
            raise AssertionError('view registration failed')
        self.generation, self.token, self.binding = value['generation'], value['token'], value['binding']
        self.client = Client(self.directory, self.binding, MEMBERS)

    def unit(self, ask, state, expected, snapshot=False):
        token = self.token
        for _ in range(68):
            value = self.pull(ask, token)
            if type(value) is not dict or 'error' in value:
                raise AssertionError('unexpected view delivery refusal')
            if (value.get('sequence'), value.get('cut'), value.get('xid'), value.get('snapshot')) != (*boundary(state), snapshot):
                raise AssertionError('wrong view boundary')
            end = self.client.frame(value)
            self.record('ms140_client_frame', slot=self.slot, **{
                k: value[k] for k in ('kind', 'snapshot', 'sequence', 'cut', 'xid',
                                      'ordinal', 'member', 'last', 'rows')})
            token = value['token']
            if end is not None:
                if self.client.bag('view') != expected:
                    raise AssertionError('client view differs from independent query bags')
                self.record('ms140_client_bags', slot=self.slot, boundary=boundary(state),
                            bags={m: [[*row, n] for row, n in sorted(self.client.bag(m).items(), key=repr)]
                                  for m in MEMBERS})
                self.token = end
                self.record('ms140_combined_applied', slot=self.slot,
                            boundary=boundary(state), snapshot=snapshot)
                return
        raise AssertionError('view frame limit exceeded')


def _view(ask, state, expected, generation, plan):
    value = ask('view')
    rows = [[list(row), weight] for row, weight in sorted(expected.items())]
    wanted = {'generation': generation, 'plan': plan, 'cut': state['cut'],
              'sequence': state['sequence'], 'query': 8,
              'types': ['text', 'bigint', 'numeric'], 'scale': 2, 'rows': rows}
    if type(value) is not dict or set(value) != set(wanted) or value != wanted:
        raise AssertionError(f'view differs at complete W1-G cut {boundary(state)}')


def _require(condition, message):
    if not condition:
        raise AssertionError(message)


def exercise(run, base, proof, history, committed):
    """Run one A/B history and one resolved ambiguous remote-commit outcome."""
    if history not in HISTORIES or type(committed) is not bool:
        raise ValueError('combined case requires history A/B and a boolean commit outcome')
    run.ms140_target = 'view'
    run.ms140_sql = W1_SQL
    run.ms140_direct = False
    equal, require, record = base.equal, proof.require, proof.record
    _require(type(run.ms140_credentials) is list and len(run.ms140_credentials) == 3,
             'missing supervised application principals')
    registered_ns = None
    with tempfile.TemporaryDirectory(prefix='ms140-combined-') as directory:
        client_dir = Path(directory) / 'slot-0'
        client_dir.mkdir(mode=0o700)
        client = ViewSubscription(0, run.ms140_credentials[0], str(client_dir), record)
        try:
            with run.process('init', fault='manual', kill=True, delayed=True) as (ask, child):
                ready = ask()
                initial = run.snapshot()
                equal(ready, {'ready': initial['cut']})
                run.observe(ask, initial)
                equal(ask(f"build 1 0 {initial['cut']}")['status'], 'pending')
                equal(ask('verify 1')['status'], 'verified')
                equal(ask(f"activate 1 {initial['cut']}")['status'], 'active')
                initial_bag = sales(initial)
                _view(ask, initial, initial_bag, 1, 'scan')

                common = run.change(initial, HISTORIES[history],
                                    [('C', 1), ('O', 102), ('O', 104), ('O', 103)])
                run.observe(ask, common)
                common_bag = sales(common)
                expected_common = {('South', 3, '3900'): 1}
                require(common_bag == expected_common, 'A/B histories do not share South (3, 3900)')
                _view(ask, common, common_bag, 1, 'scan')

                pin = {'status': 'protected', 'id': 1, 'cut': common['cut'],
                       'logical': 1, 'physical': 1, 'sequence': common['sequence'],
                       'xid': common['lineage']['receipt'][1], 'mapping': 1,
                       'rows': [[*row, weight] for row, weight in sorted(common_bag.items())]}
                equal(ask('protect 1'), pin)
                equal(ask(f"build 2 1 {common['cut']}")['status'], 'pending')
                equal(ask('verify 2')['status'], 'verified')
                equal(ask(f"activate 2 {common['cut']}")['status'], 'active')
                equal(ask(f"activate 1 {common['cut']}")['status'], 'rejected')
                _view(ask, common, common_bag, 2, 'indexed')
                equal(ask('protected 1'), pin)

                grant = ask('grant 0 1 1')
                equal(grant, {'status': 'granted', 'revision': 1})
                client.register(ask)
                registered_ns = time.monotonic_ns()
                client.unit(ask, common, common_bag, snapshot=True)
                client.ack(ask)

                require(time.monotonic_ns() - registered_ns < 60_000_000_000,
                        'subscription lifetime elapsed before fault')
                run.bucket.arm('stall')
                moved = run.change(common, MOVE, [('C', 1)])
                run.bucket.wait()
                require(run.bucket.active() > 0, 'faulted WAL PUT was not held in flight')
                print('view', file=child.stdin, flush=True)
                require(not select.select([child.stdout], [], [], 0.15)[0], 'read released during uncertain publication')
                equal(run.slot_status()['confirmed'], common['cut'])
                before = run.bucket.stats()
                if committed:
                    # The proxy reports upstream 200 but withholds the reply until death.
                    run.bucket.release('lose')
                    require(run.bucket.active() > 0 and child.poll() is None,
                            'post-commit kill did not precede confirmation')
                    equal(run.slot_status()['confirmed'], common['cut'])
                    require(not select.select([child.stdout], [], [], 0.15)[0],
                            'read released before confirmation')
                    record('ms140_combined_remote_held', history=history, upstream=200,
                           confirmed=common['cut'], cut=moved['cut'])
                record('ms140_combined_fault_hit', history=history, committed=committed,
                       boundary=boundary(moved), expected_resolution='lose' if committed else 'drop')

            if not committed:
                run.bucket.release('drop')
            after = run.bucket.stats()
            equal(after['wal_count'], before['wal_count'] + int(committed))
            added = after['wal_bytes'] - before['wal_bytes']
            require(added > 0 if committed else added == 0, 'ambiguous WAL outcome not observed')
            record('ms140_combined_wal', added=added, committed=committed)
            run.drain()
            require(run.slot_status()['confirmed'] == common['cut'],
                    'source feedback crossed the unresolved publication')
            recovered = moved if committed else common
            cold_start = time.monotonic_ns()
            with run.worker('inspect-stale') as child:
                observed = json.loads(base.line(child.stdout))
                equal(child.wait(timeout=20), 0)
                equal(child.stdout.read(1), '')
            require(time.monotonic_ns() - cold_start <= 20_000_000_000,
                    'combined cold inspection deadline')
            recovered_view = observed.pop('view')
            lifecycle = observed.pop('lifecycle')
            proof.verify_inspection(observed, recovered, run.count)
            equal(lifecycle['status'], 'active')
            recovered_bag = sales(recovered)
            _view(lambda command: recovered_view, recovered, recovered_bag, 2, 'indexed')
            require(run.slot_status()['confirmed'] == common['cut'],
                    'inspection advanced PostgreSQL feedback')
            record('ms140_combined_recovered', history=history, committed=committed,
                   boundary=boundary(recovered), prepublication_invisible=recovered == common,
                   complete_child_selected=recovered == moved)
            run.drain()
            proof.drain_process(run, expected_files=0, expected_continuation='Low',
                                expected_ready_tail=896, allow_prior_expiring=True)
            time.sleep(1.2)

            require(time.monotonic_ns() - registered_ns < 55_000_000_000,
                    'subscription lease could expire before resumed delivery')
            with run.process('resume', fault='manual') as (ask, _):
                equal(ask(), {'ready': recovered['cut']})
                run.observe(ask, moved)
                equal(run.slot_status()['confirmed'], moved['cut'])
                moved_bag = sales(moved)
                expected_move = ({('North', 2, '3500'): 1, ('South', 1, '400'): 1}
                                 if history == 'A' else
                                 {('North', 2, '1400'): 1, ('South', 1, '2500'): 1})
                require(moved_bag == expected_move, 'customer move differs from selected history')
                _view(ask, moved, moved_bag, 2, 'indexed')
                equal(ask('protected 1'), pin)

                predecessor_token = client.token
                client.unit(ask, moved, moved_bag)
                applied_token = client.token
                client.token = predecessor_token
                client.unit(ask, moved, moved_bag)
                equal(client.token, applied_token)
                client.ack(ask)

                final = run.change(moved, RETRACT_101, [('O', 101)])
                run.observe(ask, final)
                final_bag = sales(final)
                require(final_bag == AFTER_RETRACT[history],
                        'order 101 retraction did not distinguish A/B history')
                _view(ask, final, final_bag, 2, 'indexed')
                client.unit(ask, final, final_bag)
                client.ack(ask)
                equal(ask('protected 1'), pin)
                equal(ask('release 1'), {'status': 'released', 'id': 1})
                equal(ask('protected 1'), {'error': 'RS_SNAPSHOT_EXPIRED'})
                equal(client.call(ask, 'cancel', mutation=True), {'status': 'cancelled'})
                equal(ask('stats')['delivery_live'], 0)
                record('ms140_combined_complete', history=history, committed=committed,
                       before_move=boundary(common), moved=boundary(moved),
                       retracted=boundary(final), old_pin_released=True, subscriber_cancelled=True)
        finally:
            client.close()

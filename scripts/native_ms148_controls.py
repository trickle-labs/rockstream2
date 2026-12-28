"""Single-purpose controls for the bounded MS-148 live campaign."""
import time
from pathlib import Path

from native_lifecycle_fixture import DEFAULT_DAEMON, base, replacement as proof
from native_ms130_oracle import snapshot
from native_ms140_combined import ViewSubscription

# arm, permitted sizes, number of offers in a scheduled prefix
CASES = {
    'manual': ('lifecycle', (32, 1024), 12),
    'timeout': ('lifecycle', (32, 1024), None),
    'retirement': ('ordinary', (32, 1024), None),
    'keys': ('lifecycle', (1024,), None),
    'inert': ('lifecycle', (256,), None),
    'orders': ('ordinary', (1024,), 12),
    'contention': ('delivery', (32, 1024), 96),
    'l0': ('ordinary', (32, 1024), None),
}
equal, require = base.equal, proof.require


def registration(parser, argv=None, *, launch=False):
    """Use the same externally supplied pins and schedule for launch and replay."""
    parser.add_argument('revision')
    parser.add_argument('tree_sha256')
    parser.add_argument('binary_sha256')
    parser.add_argument('size', type=int, choices=(32, 256, 1024))
    parser.add_argument('arm', choices=('ordinary', 'delivery', 'lifecycle'))
    if launch:
        parser.add_argument('output', type=Path)
        parser.add_argument('--interrupt')
    parser.add_argument('--expected-daemon', default=DEFAULT_DAEMON)
    parser.add_argument('--uninterrupted', action='store_true')
    parser.add_argument('--prefix', type=int, choices=(12, 32, 96))
    parser.add_argument('--control', choices=CASES)
    args = parser.parse_args(argv)
    if args.control:
        arm, sizes, prefix = CASES[args.control]
        if ((launch and args.interrupt) or args.prefix or args.uninterrupted or args.arm != arm
                or args.size not in sizes):
            parser.error(f'{args.control} requires a separate {arm} history at {sizes}')
        args.prefix = prefix
        args.uninterrupted = args.control == 'contention'
    return args


def order_seed():
    # MS-147 stage 2e at its 32-order, 16-region endpoint, before initialization.
    customers = [*range(30, 44), 1, *range(30, 44)]
    values = ','.join(f'({201+i},{cid},1.00)' for i, cid in enumerate(customers))
    return f'INSERT INTO orders VALUES {values};'


def timeout(h):
    cut = h.state['cut']
    start = time.monotonic_ns()
    equal(h.written('build', lambda: h.ask(f'build 1 0 {cut}'))['status'], 'pending')
    h.observe('build', debit=h.n + 1)
    time.sleep(20.2)
    result = h.ask('status')
    equal([result['status'], result['operation'], result['reason']], ['cancelled', 1, 'timeout'])
    equal(h.ask(f'activate 1 {cut}'), {'status': 'rejected'})
    h.record('timeout', elapsed_ns=time.monotonic_ns() - start, status=result)
    h.observe('timeout', debit=h.n + 1)
    h.check_delivery()


def retirement(h):
    h.lifecycle(0)
    cut = h.state['cut']
    bag = snapshot(h.run.sql, 4)
    expected = dict(status='protected', id=1, cut=cut, logical=1, physical=1,
                    sequence=1, xid=0, mapping=1, rows=[[*key, n] for key, n in sorted(bag.items())])
    equal(h.written('protect', lambda: h.ask('protect 1')), expected)
    h.observe('protect', debit=1)
    sub = ViewSubscription(0, h.run.ms140_credentials[0], h.directory, proof.record)
    try:
        equal(h.written('grant', lambda: h.ask('grant 0 1 1')), {'status': 'granted', 'revision': 1})
        h.written('register', lambda: sub.register(h.ask, query=4))
        sub.unit(h.ask, h.state, bag, snapshot=True)
        h.written('ack', lambda: sub.ack(h.ask))
        h.observe('register', debit=3)
        equal(h.written('drop', lambda: h.ask(f'drop 2 1 {cut}'))['status'], 'dropped')
        h.generation = None
        h.observe('drop', debit=1)
        equal(sub.pull(h.ask, sub.token), {'status': 'end'})
        build = f'build 3 0 {cut}'
        equal(h.ask(build), {'status': 'rejected'})
        equal(h.ask('status')['operation'], 2)
        equal(h.ask('protected 1'), expected)
        h.record('sealed', pin=expected, before=h.ask('stats')['delivery_live'])
        result = h.written('unsubscribe', lambda: sub.call(h.ask, 'cancel', mutation=True))
        equal(result, {'status': 'cancelled'})
        h.observe('unsubscribe', debit=1)
        equal(h.ask('stats')['delivery_live'], 0)
        equal(h.written('build', lambda: h.ask(build))['status'], 'pending')
        h.observe('build', debit=h.n + 1)
        equal(h.ask('verify 3')['status'], 'verified')
        equal(h.written('activate', lambda: h.ask(f'activate 3 {cut}'))['status'], 'active')
        h.generation = 3
        h.observe('activate', debit=h.n + 1)
        equal(h.ask('protected 1'), expected)
        equal(h.written('release', lambda: h.ask('release 1')), {'status': 'released', 'id': 1})
        h.observe('release', debit=1)
    finally:
        sub.close()


def customers(h, case):
    h.lifecycle(0)
    groups = ([[i] for i in range(9, 41)] if case == 'inert'
              else [[1], [1, 2, *range(9, 23)]])
    for i, keys in enumerate(groups):
        h.rotate()
        h.guard()
        regions = [(key, f'R{i:02d}-{key:028d}') for key in keys]
        h.update(regions=regions)
        status = h.ask('status')
        h.record('affected', keys=keys, access=status['access'])
        equal(status['access']['copied_images'], 0)


def l0(h):
    # No forced merge. Sample the small frontier before one legal continuation.
    h.service('l0')
    for _ in range(6):
        h.guard()
        h.update()
        equal(h.ask('maintain')['cut'], h.state['cut'])
        h.observe('flush')
        if len(h.l0) >= 4:
            break
    require(len(h.l0) >= 4, 'missed four-L0 trigger')


def exercise(h, case):
    if case in ('inert', 'keys'):
        customers(h, case)
    else:
        {'retirement': retirement, 'timeout': timeout, 'l0': l0}[case](h)
    refs, _ = h.settle(case)
    if case == 'l0':
        require(refs['head']['compacted'], 'no selected four-L0 compaction')
    return 'control'

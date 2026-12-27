"""Independent integer replay of the two MS-147 profile constructions."""

import json
import unittest
from collections import deque


def ledger(current):
    steps, batch, width, restore = (
        (44, 1185, 121, 121) if current else (33, 771, 110, 99)
    )
    entry = 33 * 32 + 3 * 12 * 48 + 2 * 12 * 8 + 2 * 11 * 16 + 3
    misc = batch * steps * 9 + 64 * steps * 25 + 32 * 512 + 10000

    def index(k, n):
        # Minimum populations at B=6, through population 8,193.
        levels = 1 + sum(n + 1 >= threshold for threshold in (11, 71, 431, 2591))
        tree = levels * (12 * 48 + 1) + 1 + (levels - 1) * 12 * 24
        return (k + 8) * 11 * max(1, n.bit_length()) + k * width + tree

    def records(k, v):
        return sum(5 * (k + v) + 3 * k + index(k, n) for n in range(1, 8193))

    def head(b):
        return (
            29 * b
            + 3 * 5 * 8192
            + 16384
            + 65536 * current
            + 320 * entry
            + 32**3
            + misc
            + index(5, 8191)
            + 2 * 8192 * 32
        )

    def row(k, v):
        return 5 * (k + v) + (k + 32) * restore

    fixed = 3 * 96 * 1024 + 288 * 99 * (16 * 32 + 48) + 64 * 99 * 9
    edit = 33 * 32 + 36 * 64 + 512
    apply, verify = 2048 * edit, 128 * edit + 1024 * 32
    return dict(
        heads=2 * max((1024 // kb) * head(kb * 1024) for kb in (8, 16, 32, 64, 96)),
        data=2 * records(18, 1024),
        owners=2 * records(5, 80),
        fetch=2 * 48 * 2**20,
        seed=current * (1024 * 44 * 9 + 16 * 65536),
        hydration=2 * 197751198,
        restore=fixed + 2115 * row(18, 1024),
        lifecycle=36 * apply + 2 * verify,
        legacy=(not current) * (apply + 2 * verify),
        maps=(1056 if current else 64) * steps * (16 * 32 + 48 + 9),
        activation=7 * 96 * 1024,
        cleanup=1024 * row(18, 0) + fixed + row(5, 80),
        turn=3000000,
    )


# Upper envelope of current debits on a successful MS-147 verification.
# Reserve at most one extra physical WAL batch for exact overlap.
def verification(heads, owners, wal_heads, files, data_key=33):
    def index(k, n):
        levels = 1 + sum(n + 1 >= threshold for threshold in (11,71,431,2591))
        return ((k+8)*11*max(1,n.bit_length()) + k*121
                + levels*577 + 1 + (levels-1)*288)

    def row(k, v, n):
        return 8*k + 5*v + index(k,n)

    entry = 33*32 + 36*48 + 24*8 + 22*16 + 3
    fixed = (15*8192 + 16384 + 65536 + 320*entry + 32**3
             + 1185*44*9 + 64*44*25 + 32*512 + 10000)
    selected = (29*min(1<<20, heads*98304)
                + heads*(fixed + index(5,8191) + 32*(8192+owners)))
    wal = wal_heads*(29*98304 + fixed + index(5,0))
    # Give non-heads the deepest positions. The first WAL head may
    # occupy the overlap allowance instead of a fresh version slot.
    guaranteed = heads + max(0, wal_heads - 1)
    other = sum(row(data_key, 1024, n) for n in range(guaranteed, 8192))
    if files:
        other += 1185 * row(data_key, 1024, 0)
    owner = owners*row(5,116,8192) + files*row(5,116,0)
    seeds = 1454080 * (2 if wal_heads else 1)
    return selected + wal + other + owner + seeds + (48<<20)


class Recovery(unittest.TestCase):
    def test_inherited_inventory(self):
        n = 768
        capture = n * 1024
        queries = 2 * (n.bit_length() + 1) * 128 * n
        moves = sum(8 * i for i in range(n))
        visits = 4 * (2 << 20)
        total = capture + queries + moves + visits
        self.assertEqual(total, 13693952)
        self.assertLessEqual(total + 11 * 128 + 9 * n, 16 << 20)
        self.assertLessEqual((128 + 2048) * n, 2 << 20)
        fixed = 339269010
        restore = 27864636 + 2 * 198861728
        wide = verification(9, 17, 64, 66)
        used = fixed + restore + wide + (16 << 20)
        self.assertEqual(used, 1345157743)
        self.assertEqual(2000000000 - 210773846 - used, 444068411)
        for price, x, revised in ((capture, 360101329, 384405077),
                                  (16 << 20, 344110545, 368414293)):
            self.assertEqual((360887761 - price, 385191509 - price), (x, revised))

    def test_contract_envelope(self):
        stock = verification(128, 8192, 64, 66)
        first = verification(128, 8192, 64, 68)
        post = verification(128, 8192, 0, 0)
        self.assertEqual((stock, first, post), (913864267, 913868159, 598726964))
        fixed = 336268646 + 3000000 + 364
        variable = 2000000000 - 210773846 - fixed
        records = 2114 * (5 * (33 + 1024) + 65 * 121) + 65536
        self.assertEqual(variable - stock - records, 508228241)
        self.assertEqual(variable - first - post - records, -90502615)
        # Sensitivity only. No reachability inference from a small sample.
        reduced = verification(32, 32, 5, 68) + verification(32, 32, 0, 0)
        self.assertEqual(variable - reduced - records, 780550040)

    def test_correlated_meter(self):
        # One-row cold epochs on the pinned 64-bit layout. Price all self
        # probes even on an empty side and both output signs on every match.
        def fixed(d, r):
            return (3*(d+1) + d + 2*r + 4*(r+48) + 2*(48+72+48)
                    + 1+2+1 + (d+2+48+r+1) + 1)

        def own(i, d, r):
            steps = 22 * (2*i.bit_length() + (i+1).bit_length())
            return fixed(d, r) + 3*(d+2) + (48+r+96)*steps

        emit = 2*(64+352) + 4
        drop = 32+176
        match = (181 + 2*272 + 2*48 + 6 + 4*(272+48) + 48+6
                 + 2*(192+32+48) + 2*80 + 2*(2+216*2048) + 32+1)
        customers = sum(own(i, 2, 128) for i in range(1024))
        order_extra = max(
            own(i, 3, 144) - own(i, 2, 128) + 2
            + 5 + 288*22*i.bit_length() + match + 2*(emit+drop)
            for i in range(1024)
        )
        read = 32 * (2 + 216*22*(32).bit_length() + emit)
        kernel = customers + 32*order_extra + read
        self.assertEqual((customers, order_extra, kernel),
                         (167070528, 964125, 198861728))
        # The two equal streams in the 16-region selector witness.
        self.assertEqual(197751198 + 16*emit + 15*drop + 16*(2+216*110+emit),
                         198161262)

        h, o = 8+1, 8*2+1
        self.assertLess(h*98304, 1 << 20)
        stock = verification(h, o, 64, 66)
        first = verification(h, o, 64, 68)
        post = verification(h, o, 0, 0)
        self.assertEqual((stock, first, post), (563523425, 563527317, 248265744))
        live = 2114 * (5*(33+1024) + 65*121) + 65536
        common = 336268646 + 3000000 + 364 + live + 2*kernel
        for scans, expected in ((stock, 1328380527), (first+post, 1576650163)):
            self.assertEqual(common + scans, expected)
            self.assertLess(expected + 210773846, 2000000000)

    def test_recovery_continuation(self):
        # Independent extremes for the native writer's Sales encoding.
        sale = f'[{2**63 - 1},"{-2**127}"]'
        self.assertEqual(len(sale), 64)
        for n in range(8192):
            # Cost of 15 more key bytes at this index population.
            extra = 15 * (8 + 121 + 11 * max(1, n.bit_length()))
            self.assertLessEqual(extra, 5 * (1024 - len(sale)))
            self.assertGreater(extra, 0)  # a 1,024-byte S value would invalidate this

        fixed = 336268646 + 3000000 + 364
        protected = 210773846
        available = 2000000000 - protected - fixed
        restore = 2114 * (5*(33+1024) + 65*121) + 65536 + 2*198861728
        for drain, needed in ((False, 425588092), (True, 673853836)):
            first = verification(9, 17, 64, 68 if drain else 66)
            post = verification(9, 17, 0, 0) if drain else 0
            self.assertEqual(restore + post, needed)
            self.assertGreaterEqual(available - first, needed)

        # The depth and metadata surcharges are sensitivities. Keep both
        # passes even if compaction could remove many of the same versions.
        depth = (36*2048 + 2*128) * (11*32 + 12*64)
        capture = 2114*(44*33 + 4*12*48 + 3*12*24 + 5 + 5*1057) + 5*(98304-1024)
        compare = 8192*(2*44*33 + 1057) + 9*(98304-1024)
        metadata = 8192*(3*55*8 + 5*12*48 + 4*12*24 + 6 + 17*8) + 9*55*8
        budget = available - restore - depth - metadata
        drain = budget - capture - compare - metadata
        independent = verification(9, 17, 64, 68) + verification(9, 17, 0, 0)
        self.assertEqual(drain - independent, -15067877)

        # The seed allowance cancels. The first head displaces one data row.
        head = (verification(1, 17, 0, 0, 18) - verification(0, 17, 0, 0, 18)
                + 8*18 + 5*1024 + 26*11 + 18*121 + 578)
        self.assertEqual(head, 4989538)
        extra = 1454080 + 5*(116-80) + head
        for wal, stock_left, drain_left in (
            (64, 360887761, 44898110), (19, 572883458, 256893807)
        ):
            stock = verification(9, 17, wal, 66, 18)
            both = verification(9, 17, wal, 68, 18) + verification(9, 17, 0, 0, 18)
            self.assertEqual(budget - stock - extra, stock_left)
            self.assertEqual(drain - both - extra, drain_left)

    def test_conditional_wal_heads(self):
        # Local above durable, issued above local, pending tails (-1 idle).
        # Ignore physical limits and the stronger Build checkpoint.
        def explore(pipeline):
            work, seen = deque([(0, 0, -1)]), set()
            while work:
                a, d, t = work.popleft()
                if (a, d, t) in seen:
                    continue
                if a+d > 18:
                    return a, d, t
                seen.add((a, d, t))
                if t < 0 and d <= 3:
                    work.extend([(a, d+1, -1), (a, d+1, 0)])
                if t >= 0:
                    work.append((a, d+1, -1))  # terminal, including inline fifth
                    if t < 4:
                        work.append((a, d+1, t+1))
                if not a or pipeline:
                    for step in range(1, d+1):
                        work.append((a+step, d-step, t))
                work.append((0, d, t))  # confirmed
                work.append((0, 0, t))  # restart requires confirmed activation
            return len(seen), max(a+d for a, d, _ in seen)

        self.assertEqual(explore(False), (395, 18))
        self.assertEqual(explore(True), (10, 9, -1))

    def test_repeated_index_sensitivity(self):
        # Conditional uncompressed V2 writer. High escape expansion on C.
        customer = len(json.dumps({"C": [-(2**63), "\x01"*32]}, separators=(",", ":")))
        self.assertEqual(customer, 223)
        self.assertLessEqual(15*(customer+18+23) + 2, 4096)
        tables = 768
        excess = (8192 + 17)//15 + 2*(9+1)
        once = 96*(excess+tables) + 64*tables
        repeats = 96*(excess**2 + 2*excess + tables) + 64*(excess+tables)
        self.assertEqual((once, repeats), (177312, 31130976))
        self.assertEqual(44898110 - 2*(once+repeats), -17718466)
        self.assertEqual(256893807 - 2*4*(once+repeats), 6427503)

    def test_canonical_widths_and_table_concentration(self):
        # C/O and B encode the same rows. P is two signed i64 fields.
        # Keep full Sales count and coefficient widths even on this profile.
        source = 65536
        payload = 2*source + 9*1024 + 32*(9+43 + 33+64)
        live = (5*(payload+7+1024+5+116)
                + 121*(1024*(41+50) + 32*(41+65) + 39+37) + 65536)
        capture = (5*(payload+7+1024+5+98304)
                   + 44*(1024*(9+18) + 32*(9+33) + 7+5)
                   + 2114*(4*12*48 + 3*12*24 + 5))
        compare = 8192*(2*44*33+241) + 9*(98309-241) + (1031-241)
        self.assertEqual((live, capture, compare), (12491468, 9205878, 26647242))

        def credit(n):
            # Keep every position, including overlap. Each term uses the
            # same preceding population as the original verification price.
            p = 129 + 11*max(1, n.bit_length())
            return 18*p + 5*1024 - max(18*p+5*223, 33*p+5*64, 7*p+5*1024)

        post = sum(credit(n) for n in range(9, 8192))
        for wal, stock, drain, expected in (
            (64, 360887761, 44898110, (385191509, 95333975)),
            (19, 572883458, 256893807, (597271006, 307413472))
        ):
            first = sum(credit(n) for n in range(9+wal-1, 8192)) + 1185*credit(0)
            common = first + 27864636 - live
            extra = post + 21436140 - capture + 33324032 - compare
            self.assertEqual((stock + common, drain + common + extra), expected)

        # Counts of nonfinal blocks in the eight L0s plus one run. A
        # normal block preceding another normal entry must exceed 3,832
        # bytes including the 2-byte restart count. The square bound
        # allows the entire variable term to concentrate in one group.
        minimum = 4096 - 264 + 1 - 2
        base = payload + 2*144 + 4*minimum
        variable = 56*8192
        excess = (9*payload + 17*144 + variable)//minimum + 20
        squares = (9*base**2 + 2*base*variable + variable**2)//minimum**2
        visits = 96*(squares + 3*excess + 2*768) + 64*(excess + 2*768)
        self.assertEqual((excess, squares, visits), (481, 40213, 4275520))

    def test_cold_indexed_visits(self):
        # Forward chunks can visit all earlier orders in a final partial
        # chunk. Reverse chunks visit an order once at insertion and at
        # most once more for its unique matching customer.
        most = 0
        for images in range(1, 1025):
            for orders in range(min(32, images)+1):
                with_orders = (images+31)//32 - (images-orders)//32 if orders else 0
                most = max(most, 2*orders*with_orders, 4*orders)
        self.assertEqual(most, 128)
        self.assertEqual(2*most + 32, 288)
        self.assertEqual(len(str(32*(10**18-1))), 20)
        self.assertEqual(len(str(32*(10**18-1)*10**22)), 42)

    def test_reconciliation(self):
        old, new = ledger(False), ledger(True)
        self.assertEqual(
            {k: new[k] - old[k] for k in old if old[k] != new[k]},
            {
                "heads": 82806784,
                "data": 3244032,
                "owners": 901120,
                "seed": 1454080,
                "restore": 2326500,
                "legacy": -8986624,
                "maps": 25236288,
                "cleanup": 1127214,
            },
        )
        for column, selected in ((old, 517012467), (new, 560488435)):
            self.assertEqual(
                sum(column[k] for k in ("heads", "data", "owners", "fetch")),
                2 * selected,
            )
        self.assertEqual(sum(old.values()), 1789226154)
        self.assertEqual(sum(new.values()), 1897335548)

        cap = 2_000_000_000
        retry = cap - sum(old.values())
        self.assertEqual(retry, 210773846)
        self.assertEqual(cap - sum(new.values()), 102664452)
        self.assertEqual(sum(new.values()) + retry - cap, 108109394)


if __name__ == "__main__":
    unittest.main()

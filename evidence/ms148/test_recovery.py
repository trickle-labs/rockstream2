"""Independent integer replay of the two MS-147 profile constructions."""

import unittest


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


class Recovery(unittest.TestCase):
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

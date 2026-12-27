"""Focused MS-147 cold Ack regression with a disposable MS-140 fixture."""
import hashlib
from pathlib import Path
import signal
import sys
import tempfile
import time

from native_lifecycle_fixture import base, fixture, replacement
from native_ms145_diagnostic import AppSubscription, KEYS_AB, Q4_SQL, TX_A, TX_B, check_exclusion


def exercise(run, proof, directory):
    run.ms140_sql = Q4_SQL
    run.ms147 = True
    client = AppSubscription(0, run.ms140_credentials[0], directory, proof.record)
    try:
        with run.process('init', fault='manual', kill=True) as (ask, _):
            ready = ask()
            seed = run.snapshot()
            base.equal(ready, {'ready': seed['cut']})
            run.observe(ask, seed)
            base.equal(ask('grant 0 1 1')['status'], 'granted')
            client.register(ask)
            client.unit(ask, seed, snapshot=True)
            client.ack(ask)
            base.equal(ask(f"build 1 0 {seed['cut']}")['status'], 'pending')
            a = run.change(seed, TX_A, KEYS_AB)
            run.observe(ask, a)
            client.unit(ask, a)
            base.equal(client.mutate(ask, 'ack', client.token), {'status': 'pending'})
            b = run.change(a, TX_B, KEYS_AB)
            run.observe(ask, b)
            c = run.change(b, TX_A, KEYS_AB)
            run.observe(ask, c)
            base.equal(ask('status')['status'], 'pending')
        # The original worker was killed and outstanding operations drained.
        # Put D in the source before the fresh owner can poll for work.
        d = run.change(c, TX_B, KEYS_AB)
        with run.process(fault='manual') as (ask, _):
            base.equal(ask(), {'ready': c['cut']})
            time.sleep(0.25)
            base.equal(ask('stats')['cut'], c['cut'])
            client.ack(ask)
            run.observe(ask, d)
            for state in (b, c, d):
                client.unit(ask, state)
                client.ack(ask)
            base.equal(client.pull(ask, client.token), {'status': 'current'})
            proof.record('cold_ack', applied=a['cut'], recovered=c['cut'], continued=d['cut'])
    finally:
        client.close()


def main(binary):
    check_exclusion()
    signal.signal(signal.SIGALRM, base.timeout)
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    with fixture(*replacement.source_pin(replacement.ROOT), binary, digest, 5, 'ms140') as resources:
        run, _, proof = resources
        with tempfile.TemporaryDirectory() as directory:
            exercise(run, proof, Path(directory))


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve(strict=True))

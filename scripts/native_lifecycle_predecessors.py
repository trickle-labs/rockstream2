"""Bounded predecessor cases using the supervised native fixture."""
import importlib.util
from pathlib import Path

COUNTS = {
    "twin0a": 0, "twin5a": 5, "rows32": 5, "rows33": 5,
    "additive": 5, "admission": 5, "tail66": 5, "tail67fence-two": 0,
    "tail68": 5, "tail577": 5,
    "ms105-twin0": 0, "ms105-twin1": 0, "ms105-unavailable": 0,
    "ms106-group-positive": 5, "ms106-group-negative": 5,
}


def overlap_driver():
    spec = importlib.util.spec_from_file_location(
        "native_overlap_predecessor", Path(__file__).with_name("check-native-overlap.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def supervised(original, run):
    original.worker = run.worker
    original.process = run.process
    original.drain = run.drain
    return original


def unavailable(run, base):
    with run.process("init") as (ask, _):
        base.equal(ask(), {"ready": run.seed()})
    cut = run.cuts[-1]
    expected = base.oracle(run.sql, cut)
    deleted = run.bucket.stats()["deletions"]
    run.bucket.arm("deny")
    run.reject("native: ", mode="inspect")
    run.bucket.wait()
    run.bucket.release()
    run.drain()
    base.equal(run.bucket.stats()["deletions"], deleted)
    base.equal(base.confirmed(run.sql), cut)
    run.inspect(expected)


def exercise(run, base, proof, site, pins):
    if site not in COUNTS:
        raise ValueError("unsupported predecessor case")
    if type(pins) is not tuple or len(pins) != 4:
        raise ValueError("four fixture pins required")
    if run.case != "lifecycle" or run.count != COUNTS[site] or run.workers != 0:
        raise ValueError("wrong or previously used predecessor fixture")
    run.check_budget(20)
    base.equal(run.sql("SELECT count(*) FROM pg_replication_slots"), "0")
    base.equal(run.bucket.inventory(), {})
    run.case = site
    proof.record("predecessor_start", site=site, count=run.count)
    if site.startswith("ms105-"):
        original = supervised(base.Run(run.binary, run.root, run.sql, run.bucket), run)
        if site == "ms105-unavailable":
            unavailable(original, base)
        else:
            base.twins(original, int(site[-1]), False)
    elif site.startswith("ms106-"):
        overlap = overlap_driver()
        original = supervised(overlap.Run(run.binary, run.root, run.sql, run.bucket), run)
        original.result_count = "5"
        overlap.group_failure(original, 60 if site.endswith("positive") else -60)
    elif site in ("twin0a", "twin5a"):
        proof.continuation(run, -2, repeat=site == "twin5a")
    elif site in ("rows32", "rows33"):
        proof.replacement_guard(run, site)
    elif site == "additive":
        proof.additive(run)
    elif site == "admission":
        proof.record_fixture_pin(run, site, *pins)
        proof.initial_admission(run)
    elif site == "tail577":
        proof.low577_recovery(run, *pins)
    else:
        proof.recovery_tail(run, 64, *pins)
    run.drain()
    run.check_budget()
    proof.record("predecessor_complete", site=site, workers=run.workers)

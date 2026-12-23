"""Bounded predecessor cases using the supervised MS-110 fixture."""

COUNTS = {
    "twin0a": 0, "twin5a": 5, "rows32": 5, "rows33": 5,
    "admission": 5, "tail66": 5, "tail67fence-two": 0,
    "tail68": 5, "tail577": 5,
}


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
    if site in ("twin0a", "twin5a"):
        proof.continuation(run, -2, repeat=site == "twin5a")
    elif site in ("rows32", "rows33"):
        proof.replacement_guard(run, site)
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

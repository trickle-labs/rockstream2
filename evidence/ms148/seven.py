"""Reconcile gated seven-L0 traces. Extended from workers/check-jobs.py at db446f71."""

import json
import re
import sys
from collections import Counter, defaultdict
from itertools import groupby
from pathlib import Path

ROOT = "ms147-v1/test/"
ULID = r"[0-7][0-9A-HJKMNP-TV-Z]{25}"
MIB = 1 << 20


def wal_path(number):
    return f"{ROOT}wal/{number:020}.sst"


def check_work(row):
    match = re.search(r" work=([0-9]+) ", row)
    assert match and 0 < int(match[1]) <= 2_000_000_000 - 210_773_846, row


def check_open(charges, envelope):
    assert charges.keys() <= {"wal", "control", "work"}
    control = charges.get("control", [])
    if envelope == "stock":
        assert len(charges["work"]) <= 25 and sum(charges["work"]) <= 3 * MIB // 4
        assert len(control) <= 4 and sum(control) <= MIB // 4
    else:
        assert len(charges["work"]) <= 54 and sum(charges["work"]) <= 6 * MIB
        assert len(control) <= 4 and sum(control) <= MIB
    assert len(charges["wal"]) <= 2 and sum(charges["wal"]) <= MIB // 2


def prefix_history(lines, envelope, arm, successor):
    """Replay only the gated fixture's construction, including discarded close writes."""
    begin = lines.index(f"BEGIN reach mode=reach-seven-{arm}")
    events = iter(lines[begin + 1 : successor])
    markers = (
        "BEGIN owner",
        "END owner",
        "CUT ",
        "BEGIN drain",
        "END drain",
        "DRAIN ",
        "BEGIN reject",
        "END reject",
        "CLEANUP ONLY",
        "DETACHED ",
        "DELAYED ",
        "CUSTODY ",
        "FAULT rejected fence",
    )
    assert not any(
        line.startswith(markers + ("PUT ", "CONFIRMED ")) for line in lines[:begin]
    )
    assert not any(line.startswith(markers) for line in lines[successor:])
    charged = defaultdict(list)
    counts = Counter()
    outputs = set()
    objects = size = 0
    n = total = 0

    def take():
        row = next(events, None)
        assert row, "incomplete construction"
        return row

    def exact(expected):
        row = take()
        assert row == expected, (row, expected)

    def match(pattern):
        row = take()
        found = re.fullmatch(pattern, row)
        assert found, (row, pattern)
        return found

    def start(label):
        nonlocal n, total
        exact("BEGIN " + label)
        charged.clear()
        n = total = 0

    def put(
        kind, revision=None, *, pool="work", fence=False, fault=None, detached=False
    ):
        nonlocal n, total, objects, size
        tag, actual, amount, ok, path = take().split()
        assert (tag, actual, ok) == ("PUT", pool, "true")
        amount = int(amount)
        assert 0 <= amount <= 2 * MIB and (amount == 0) == fence
        if kind == "wal":
            assert path == wal_path(revision) and amount <= MIB // 2
        elif kind == "compacted":
            assert re.fullmatch(ROOT + rf"compacted/{ULID}\.sst", path)
            assert path not in outputs
            outputs.add(path)
        elif kind == "gc":
            assert path == f"{ROOT}gc/{revision}.boundary" and amount <= 20
        else:
            assert path == f"{ROOT}{kind}/{revision:020}.{kind}"
            if kind == "manifest":
                assert amount <= 524_248
        charged[pool].append(amount)
        counts["attempts"] += 1
        counts["charged_bytes"] += amount
        if fault:
            exact(f"{fault} {path}")
            counts[fault] += 1
            return
        n += 1
        total += amount
        exact(f"CONFIRMED {amount} {n} {total}")
        counts["confirmations"] += 1
        counts["confirmed_bytes"] += amount
        if detached:
            counts["detached_close_confirmations"] += 1
        else:
            objects += 1
            size += amount

    def cut(label, status="Submitted", gap=0):
        if envelope == "stock":
            assert 0 < objects < 768 and 0 < size < 48 * MIB
        else:
            assert 0 < objects < 2560 and 0 < size < 256 * MIB
        exact(
            f"CUT {label} manifest={manifest} jobs={jobs} seq={seq} epoch={epoch} "
            f"gap={gap} k=0 files={files} stage={stage}/{tail} objects={objects} "
            f"bytes={size} l0={l0} job={prior} status={status} sources=5"
        )

    # Follow the sequential IDs within each parent stream up to the scheduled fork.
    # The running fork and all nine writes during close remain on the parent.
    put("manifest", 1)
    put("manifest", 2)
    put("wal", 1, pool="wal", fence=True)
    put("manifest", 3)
    parent = Counter(manifest=3, wal=1)
    for row in lines[begin + 1 + 2 * 4 : begin + 1 + 2 * 60 : 2]:
        kind = row.split()[4].split("/")[2]
        assert kind in ("wal", "manifest", "compactions", "compacted")
        parent[kind] += 1
        put(kind, parent[kind], pool="wal" if kind == "wal" else "work")
    assert parent == {"manifest": 13, "compactions": 8, "wal": 30, "compacted": 9}
    put("wal", 31, pool="wal")
    put("compactions", 9)
    put("compactions", 10)
    manifest, jobs, seq, epoch = 13, 10, 30, 1
    files, stage, tail, l0 = 1, "Normal", 1080, 4
    scheduled = objects, size
    put("compactions", 11)
    running = objects, size
    exact("DETACHED parent close")
    for kind, revision in [
        ("compactions", 12),
        ("compacted", None),
        ("compactions", 13),
        ("manifest", 14),
        ("manifest", 15),
        ("compactions", 14),
        ("compacted", None),
        ("manifest", 16),
        ("manifest", 17),
    ]:
        put(kind, revision, detached=True)
    [scheduled_cut] = [s for s in lines if s.startswith("CUT scheduled ")]
    job = re.search(rf" job=({ULID}) ", scheduled_cut)
    assert job
    prior = job[1]
    objects, size = scheduled
    cut("scheduled", "Scheduled")
    objects, size, jobs = *running, 11
    cut("running", "Running")
    objects, size, jobs = *scheduled, 10

    start("reject")
    manifest += 1
    put("manifest", manifest)
    put("wal", 32, pool="wal", fence=True, fault="FAULT rejected fence")
    check_open(charged, envelope)
    check_work(
        match(
            r"END reject work=\d+ error=Unavailable error: wal unavailable \(object store error\)"
        )[0]
    )
    cut("gap", "Scheduled", gap=1)

    checkpoint = None
    through = 31

    def drain(gap):
        nonlocal manifest, seq, epoch, files, stage, tail, l0, checkpoint
        start("drain must=true")
        verified = (
            f"DRAIN VERIFIED files={files} after={through - files} through={through} "
            f"seq={seq} manifest_epoch={epoch + gap} verified_epoch={epoch} "
            f"continuation={stage} ready_tail={tail} checkpoints="
        )
        if checkpoint is None:
            checkpoint = match(verified + r"([a-f0-9-]{36}:8:[0-9]+)")[1]
        else:
            exact(verified + checkpoint)
        put("manifest", manifest + 1)
        epoch += gap + 1
        exact(
            f"DRAIN OPENED prior_epoch={epoch - 1} writer_epoch={epoch} files={files} "
            f"continuation={stage} checkpoints={checkpoint}"
        )
        put("compacted")
        put("manifest", manifest + 2)
        put("manifest", manifest + 3)
        if envelope == "stock":
            assert len(charged["work"]) <= 6 and sum(charged["work"]) <= MIB // 4
        else:
            assert len(charged["work"]) <= 12 and sum(charged["work"]) <= 7 * MIB // 2
        manifest += 3
        seq += 1
        l0 += 1
        exact(
            f"DRAIN COMPLETE files={files} epoch={epoch} replay_after={through} "
            f"last_l0_seq={seq} next_wal={through + 1} continuation=Low ready_tail=709 "
            f"checkpoints={checkpoint}"
        )
        check_work(match(r"END drain work=\d+ result=Ok\(\(\)\)")[0])
        files, stage, tail = 0, "Low", 709
        if gap:
            cut("five", "Scheduled")
        else:
            cut("early")

    drain(gap=1)
    start("drain must=false")
    check_work(
        match(
            r'END drain work=\d+ result=Err\("drain requires a 63–68 file suffix or an interrupted open"\)'
        )[0]
    )

    for _ in range(2):
        for i in range(32):
            if envelope == "stock" and epoch in (24, 47):
                # Each historical collection ends that command. Only the first prunes.
                start("owner")
                if epoch == 24:
                    manifest += 1
                    put("manifest", manifest, pool="control")
                    checkpoint = "-"
                for boundary in ("manifest", "compactions"):
                    put("gc", boundary, pool="control")
                assert (
                    len(charged["control"]) <= 4 and sum(charged["control"]) <= MIB // 2
                )
                cleanup = match(
                    r"CLEANUP ONLY recovery reserve after offline collection: "
                    r"(\d+) objects, (\d+) bytes, new explicit authorization"
                )
                assert int(cleanup[1]) == files + 18 and int(cleanup[2]) < size
                objects, size = int(cleanup[1]), int(cleanup[2])
                cut("post-collection")
            start("owner")
            put("manifest", manifest + 1)
            put("wal", through + 1, pool="wal", fence=True)
            put("manifest", manifest + 2)
            put("compactions", jobs + 1)
            put("compactions", jobs + 2)
            put("compactions", jobs + 3, fault="DELAYED no-effect")
            put("wal", through + 2, pool="wal")
            manifest += 2
            jobs += 2
            through += 2
            files += 2
            epoch += 1
            seq += 1
            tail = 392 - 64 * (i % 6)
            check_work(match(rf"END owner epoch={epoch} work=\d+ elapsed=\S+")[0])
            exact("DETACHED interrupted writer close")
            put("manifest", manifest + 1, detached=True)
            check_open(charged, envelope)
            exact(f"CUSTODY isolated owner epoch={epoch}")
            cut("interrupted")
        drain(gap=0)
    assert next(events, None) is None
    assert (through, seq, epoch, jobs, l0) == (159, 97, 69, 138, 7)
    assert counts["confirmations"] + 65 == counts["attempts"]
    assert counts["charged_bytes"] - counts["confirmed_bytes"] == 64 * 722
    return prior, dict(counts)


def check(lines, envelope, arm, refusal=False):
    if not __debug__:
        raise RuntimeError("Run without -O")
    assert envelope in ("stock", "ms148")
    assert arm in ("jobs", "delay", "reject", "three")
    dose = {"three": 3, "reject": 1}.get(arm, 0)

    def rows(prefix):
        return [line for line in lines if line.startswith(prefix)]

    assert rows("BEGIN reach ") == [f"BEGIN reach mode=reach-seven-{arm}"]
    assert lines.index(rows("BEGIN reach ")[0]) < lines.index("BEGIN successor")
    if refusal:
        assert not rows("test result: ok.")
        assert (envelope, arm) == ("stock", "three")
        assert not rows("END reach ") and not rows("BEGIN ordinary")
        assert not rows("ACK ") and not rows("END successor ")
        assert rows("test result: FAILED.")
    else:
        assert rows("END reach ") == [f"END reach mode=reach-seven-{arm}"]
        assert len(rows("test result: ok. 1 passed;")) == 1
        assert not rows("test result: FAILED.") and not rows("REFUSED successor ")
        assert (
            lines.index("BEGIN ordinary")
            < lines.index("END ordinary")
            < lines.index(rows("END reach ")[0])
        )
    start = lines.index("BEGIN successor")
    assert rows("BEGIN successor") == ["BEGIN successor"]
    prior, construction = prefix_history(lines, envelope, arm, start)
    for row in rows("END successor ") + rows("REFUSED successor "):
        check_work(row)
    if refusal:
        denied = [
            line
            for line in lines[start:]
            if line.startswith("PUT ") and " false " in line
        ]
        assert denied == [
            "PUT work 762 false ms147-v1/test/compactions/00000000000000000154.compactions"
        ]
        assert len(rows("REFUSED successor ")) == 1
        assert rows("REFUSED successor ")[0].endswith(
            'error=activate deadline close=Err("storage reserve exhausted")'
        )
        finish = lines.index(denied[0])
    else:
        finish = lines.index("BEGIN ordinary")
    charges, confirmations = defaultdict(list), Counter()
    jobs, sources, frames = defaultdict(list), {}, []
    outputs = []
    for line in lines[start:finish]:
        if line.startswith("PUT "):
            _, pool, size, ok, path = line.split()
            assert ok == "true"
            charges[pool].append(int(size))
            if path.endswith(".compactions"):
                frames.append(int(path.split("/")[-1].split(".")[0]))
            if "/compacted/" in path and int(size) > 65536:
                outputs.append((path, int(size)))
        elif line.startswith("CONFIRMED "):
            _, size, n, total = line.split()
            confirmations[int(size)] += 1
            assert (sum(confirmations.values()), sum(confirmations.elements())) == (
                int(n),
                int(total),
            )
        elif line.startswith("FRAME "):
            _, revision, job, status, source = line.split(maxsplit=4)
            if "SortedRun(0)" not in source:
                continue
            assert int(revision) in frames
            ids = set(re.findall(r"Ulid\((\d+)\)", source))
            assert len(ids) == 4 and sources.setdefault(job, ids) == ids
            jobs[job].append((int(revision), status))
    assert frames and frames == list(range(139, 139 + len(frames)))
    check_open(charges, envelope)
    assert len(charges["wal"]) == 2 and charges["wal"][0] == 0 < charges["wal"][1]
    assert [
        line.split()[4] for line in lines[start:finish] if line.startswith("PUT wal ")
    ] == [wal_path(160), wal_path(161)]
    assert (
        len(outputs)
        == len({path for path, _ in outputs})
        == (1 if refusal else 2) + dose
    )
    assert rows("FAULT rejected output ") == [
        f"FAULT rejected output {path}" for path, _ in outputs[:dose]
    ]
    for _, size in outputs[:dose]:
        confirmations[size] += 1
    assert confirmations == Counter(
        size for values in charges.values() for size in values
    )
    if refusal:
        assert len(charges["work"]) == 25 and len(charges["wal"]) == 2
        return {
            "prefix": construction,
            "refused": denied,
            "dispatched_work": [25, sum(charges["work"])],
            "rejected": outputs[:dose],
        }
    assert sorted({rev for job in jobs.values() for rev, _ in job}) == frames
    assert len(jobs) == 2 and prior in jobs
    other = next(j for j in jobs if j != prior)
    assert sources[prior].isdisjoint(sources[other])
    for job, history in jobs.items():
        assert [rev for rev, _ in history] == list(
            range(history[0][0], history[0][0] + len(history))
        )
        sequence = [s for s, _ in groupby(status for _, status in history)]
        retry = ["Scheduled", "Running"] * dose if job == prior else []
        assert sequence == [
            "Submitted",
            "Scheduled",
            "Running",
            *retry,
            "Compacted",
            "Completed",
        ]
    assert next(i for i, s in jobs[prior] if s == "Completed") < jobs[other][0][0]
    assert rows(f"JOB {other} status=Completed sources=5")
    for prefix in ("FAULT delayed output ", "RELEASE output "):
        assert rows(prefix) == ([prefix + outputs[0][0]] if arm == "delay" else [])
    assert len(rows("END successor ")) == 1 and rows("END successor ")[0].endswith(
        " l0=0 seq=98 epoch=70"
    )
    assert len(rows("END ordinary")) == 1
    assert set(charges) == {"control", "work", "wal"}
    if arm != "jobs":
        assert (
            lines.index("BUILD cut=27 keys=1024")
            < lines.index("CANCEL cut=27 keys=0")
            < lines.index(rows("ACK cut=26 ")[0])
        )
    assert rows("PIN ") == [
        'PIN {"acknowledged":[28,null,null],"cuts":[28],"pin_cut":26}'
    ]
    region = "R" + "0" * 31
    expected = [
        [[f"R{i:031d}", 2, "4" if i else "29", 1] for i in range(16)],
        [[region, 2, "29", -1], [region, 2, "30", 1]],
        [[region, 2, "30", -1], [region, 2, "31", 1]],
    ]
    assert rows("ACK ") == [
        f"ACK cut={i} snapshot={str(i == 26).lower()} rows="
        + json.dumps(r, separators=(",", ":"))
        for i, r in enumerate(expected, 26)
    ]
    ordinary = defaultdict(list)
    confirmed = sum(confirmations.values()) - dose
    confirmed_size = sum(confirmations.elements()) - sum(n for _, n in outputs[:dose])
    unconfirmed = Counter()
    gc = set()
    conflict = Counter()
    for row in lines[finish + 1 : lines.index("END ordinary")]:
        if row.startswith("PUT "):
            _, pool, size, ok, path = row.split()
            assert ok == "true"
            if pool == "wal":
                assert path == wal_path(162 + len(ordinary[pool]))
            ordinary[pool].append(int(size))
            if pool == "control" and path.endswith(".manifest"):
                gc.add(path)
            if pool == "work" and path in gc:
                conflict[int(size)] += 1
                if envelope == "ms148":
                    assert len(rows(f"STORE failed {path} ")) == 1
            unconfirmed[int(size)] += 1
        if row.startswith("CONFIRMED "):
            _, size, n, total = row.split()
            size = int(size)
            confirmed += 1
            confirmed_size += size
            assert (int(n), int(total)) == (confirmed, confirmed_size)
            assert unconfirmed[size] > 0
            unconfirmed[size] -= 1
    assert len(ordinary["wal"]) == (4 if arm == "jobs" else 6)
    assert all(0 < n <= 512 * 1024 for n in ordinary["wal"])
    assert +unconfirmed == conflict and sum(conflict.values()) <= (
        0 if arm == "jobs" else 1
    )
    if envelope == "ms148":
        assert len(rows("STORE failed ")) == sum(conflict.values())

    def totals(groups):
        return {k: [len(v), sum(v)] for k, v in groups.items()}

    return {
        "prefix": construction,
        "startup": totals(charges),
        "through_close": totals(ordinary),
        "unconfirmed": list(unconfirmed.elements()),
        "completed": {
            k: next(i for i, s in history if s == "Completed")
            for k, history in jobs.items()
        },
    }


if __name__ == "__main__":
    envelope, arm, path = sys.argv[1:4]
    assert sys.argv[4:] in ([], ["--refused"])
    refusal = sys.argv[4:] == ["--refused"]
    with Path(path).open("rb") as log:
        data = log.read(2 * MIB + 1)
    assert len(data) <= 2 * MIB, "oversized component trace"
    lines = data.decode().splitlines()
    print(path, check(lines, envelope, arm, refusal))
    prefixes = [
        "DELAYED no-effect ",
        "CUSTODY isolated ",
        "DRAIN COMPLETE files=64 ",
        "CONFIRMED ",
    ]
    prefixes += (
        ["PUT work 762 false ", "REFUSED successor ", "FAULT rejected output "]
        if refusal
        else ["ACK cut=27 ", "END ordinary", "FRAME "]
    )

    def reject(mutant, cause):
        try:
            check(mutant, envelope, arm, refusal)
        except (AssertionError, IndexError, KeyError, ValueError):
            return
        raise AssertionError(cause)

    owner = lines.index("BEGIN owner")
    wal = next(i for i, line in enumerate(lines) if line.endswith(wal_path(33)))
    assert owner < wal and lines[wal].startswith("PUT wal ")
    reject(lines[:owner] + ["BEGIN owner"] + lines[owner:], "duplicate owner start")
    reject(lines[:wal] + lines[wal + 1 :], "omitted owner WAL PUT")
    reject(lines[: wal + 1] + lines[wal + 2 :], "omitted owner WAL confirmation")
    reject(lines[:wal] + lines[wal + 2 :], "omitted owner WAL and confirmation")
    for label, before, after in [
        ("PUT wal ", wal_path(33), wal_path(35)),
        ("CUT interrupted ", "seq=32 ", "seq=33 "),
        ("CUT interrupted ", "epoch=4 ", "epoch=5 "),
        ("DRAIN VERIFIED ", "verified_epoch=35 ", "verified_epoch=36 "),
        ("DRAIN COMPLETE ", "next_wal=96 ", "next_wal=95 "),
        ("FAULT rejected fence ", wal_path(32), wal_path(33)),
    ]:
        mutant = lines.copy()
        i = next(
            i
            for i, line in enumerate(lines)
            if line.startswith(label) and before in line
        )
        mutant[i] = mutant[i].replace(before, after)
        reject(mutant, label + before)
    for prefix in prefixes:
        index = next(
            i
            for i, l in enumerate(lines)
            if l.startswith(prefix)
            and (prefix != "CONFIRMED " or i > lines.index("BEGIN successor"))
            and (prefix != "FRAME " or "SortedRun(0)" in l)
        )
        reject(lines[:index] + lines[index + 1 :], prefix)
    reject(lines + ["test result: ok. 1 passed;"], "forged success")
    if not refusal:
        mutant = lines.copy()
        a, b, _ = [i for i, line in enumerate(lines) if line.startswith("ACK ")]
        mutant[a], mutant[b] = mutant[b], mutant[a]
        reject(mutant, "reordered Ack")
        reject(
            lines[:index] + lines[index : index + 1] + lines[index:], "duplicate frame"
        )
    print(
        "rejected 10 construction mutations, seven omissions and forged success"
        + ("" if refusal else ", reordered Ack and duplicate frame")
    )

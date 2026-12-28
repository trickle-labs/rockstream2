"""Reconcile gated seven-L0 traces. Extended from workers/check-jobs.py at db446f71."""

import json
import re
import sys
from collections import Counter, defaultdict
from itertools import groupby
from pathlib import Path


def check(lines, envelope, arm, refusal=False):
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
    assert len(rows("FAULT rejected fence ")) == 1
    assert len(rows("DELAYED no-effect ")) == len(rows("END owner ")) == 64
    epochs = [*range(4, 36), *range(37, 69)]
    assert rows("CUSTODY isolated owner ") == [
        f"CUSTODY isolated owner epoch={epoch}" for epoch in epochs
    ]
    assert [int(s.split()[2][6:]) for s in rows("END owner ")] == epochs
    assert all(
        0 < int(re.search(r"work=(\d+)", s)[1]) <= 2_000_000_000 - 210_773_846
        for s in rows("END owner ") + rows("END drain ") + rows("END successor ")
    )
    assert len(rows("END drain ")) == 4
    assert (
        "drain requires a 63–68 file suffix or an interrupted open"
        in rows("END drain ")[1]
    )
    assert len(rows("CLEANUP ONLY ")) == (2 if envelope == "stock" else 0)
    assert len(rows("DRAIN COMPLETE files=64 ")) == 2

    def cuts(label):
        return [
            dict(pair.split("=", 1) for pair in s.split()[2:])
            for s in rows("CUT " + label + " ")
        ]

    early = cuts("early")
    assert [(c["l0"], c["files"], c["seq"], c["epoch"], c["stage"]) for c in early] == [
        ("6", "0", "64", "36", "Low/709"),
        ("7", "0", "97", "69", "Low/709"),
    ]
    prior = early[0]["job"]
    for label, status in [
        ("scheduled", "Scheduled"),
        ("running", "Running"),
        ("gap", "Scheduled"),
        ("five", "Scheduled"),
    ]:
        [cut] = cuts(label)
        assert (
            cut["job"] == prior
            and cut["status"] == status
            and cut["gap"] == str(int(label == "gap"))
        )
    for cut in early + cuts("interrupted"):
        assert int(cut["objects"]) < (768 if envelope == "stock" else 2560)
        assert int(cut["bytes"]) < ((48 if envelope == "stock" else 256) << 20)
        assert (cut["gap"], cut["k"], cut["sources"]) == ("0", "0", "5")
    assert all(
        c["job"] == prior and c["status"] == "Submitted"
        for c in early + cuts("interrupted")
    )
    assert [(c["l0"], int(c["files"])) for c in cuts("interrupted")] == [
        (str(l0), 2 * i) for l0 in (5, 6) for i in range(1, 33)
    ]
    start = lines.index("BEGIN successor")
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
    assert frames == list(range(frames[0], frames[-1] + 1))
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
            range(history[0][0], history[-1][0] + 1)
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
    assert len(charges["work"]) <= (25 if envelope == "stock" else 54)
    assert sum(charges["work"]) <= (768 * 1024 if envelope == "stock" else 6 << 20)
    assert len(charges["control"]) <= 4 and sum(charges["control"]) <= (
        256 * 1024 if envelope == "stock" else 1 << 20
    )
    assert (
        len(charges["wal"]) == 2
        and charges["wal"][0] == 0
        and 0 < charges["wal"][1] <= 512 * 1024
    )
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
    unconfirmed = Counter()
    gc = set()
    conflict = Counter()
    for row in lines[finish + 1 : lines.index("END ordinary")]:
        if row.startswith("PUT "):
            _, pool, size, ok, path = row.split()
            assert ok == "true"
            ordinary[pool].append(int(size))
            if pool == "control" and path.endswith(".manifest"):
                gc.add(path)
            if pool == "work" and path in gc:
                conflict[int(size)] += 1
                if envelope == "ms148":
                    assert len(rows(f"STORE failed {path} ")) == 1
            unconfirmed[int(size)] += 1
        if row.startswith("CONFIRMED "):
            size = int(row.split()[1])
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
        "startup": totals(charges),
        "through_close": totals(ordinary),
        "unconfirmed": list(unconfirmed.elements()),
        "completed": {
            k: next(i for i, s in history if s == "Completed")
            for k, history in jobs.items()
        },
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without -O")
    envelope, arm, path = sys.argv[1:4]
    assert sys.argv[4:] in ([], ["--refused"])
    refusal = sys.argv[4:] == ["--refused"]
    lines = Path(path).read_text().splitlines()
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
        "rejected seven omissions and forged success"
        + ("" if refusal else ", reordered Ack and duplicate frame")
    )

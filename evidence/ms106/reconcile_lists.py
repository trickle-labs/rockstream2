"""Replay the archived MS-106 LIST model. No live I/O or provider traffic."""
from collections import Counter
from hashlib import sha256
from io import BytesIO
from itertools import product
import json
from pathlib import Path
import tarfile
from urllib.parse import quote


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def checked(path, digest):
    with path.open("rb") as source:
        limit = 3 << 20  # Largest checked input is 2,120,027 bytes.
        data = source.read(limit + 1)
    require(len(data) <= limit, "archive too large")
    require(sha256(data).hexdigest() == digest, f"archive digest mismatch for {path.name}")
    return data


def archives(root):
    # Only consume pinned archives, read the ten result members in memory.
    files = {
        "read5-ordinary": "d5395354c45a77163d237365ca273331e59eea405c3d4d96110a17b60239d778",
        "read5-instrumented": "269b6743534cd61f93934450bbff3b17b6b5ee448231d15b0f2205ba433e150a",
        "http-byte-comparison": "aad004657ce23d11ddb62b0fbb9e5bc382f6787646717c885ae88e8bd727dde5",
        "instrumented-partial": "3df5a35b76d63b296297f9f9896e41c49d4c77bdcb4257da8eff2f643b91c446",
    }
    groups = {}
    for name, digest in files.items():
        lines = checked(root / (name + ".jsonl"), digest).splitlines()
        groups[name] = [json.loads(line) for line in lines[1:]]
    retry = root / "retry-notification-complete-b62a44df"
    sums = checked(retry / "SHA256SUMS", "76ef3e21458ee173ab90e73c7fd5795a42d2a7339bd8cd75c85a9215bda58905")
    groups["retry"] = [json.loads(checked(retry / name, digest))
                       for digest, name in (line.split() for line in sums.decode().splitlines())
                       if name.startswith("rep-") and name.endswith(".json")]
    raw = checked(root / "instrumented-remaining-2bcff11.tar.gz",
                  "c7e97b4a1216b49e8999361a9ef87dc28a5e616a7ab9e8e0924bfa5fcc31e477")
    with tarfile.open(fileobj=BytesIO(raw), mode="r:gz") as archive:
        manifest = json.load(archive.extractfile("ms106-remaining-2bcff11/manifest.json"))
        rest = [json.load(archive.extractfile(m)) for m in archive
                if m.isfile() and m.name.count("/") == 1 and "/rep-" in m.name and m.name.endswith(".json")]
    first = groups.pop("instrumented-partial")
    require((len(first), len(rest)) == (7, 10), "incomplete 10 Hz runs")
    groups["10Hz"] = first + rest
    failed = tuple(manifest["failed_arm_excluded"])
    require(failed == (1, 0, 2), "unexpected failed arm")
    for name, arms in groups.items():
        expected = set(product(range(3), (0, 8), (1, 2, 5)))
        if name == "10Hz":
            expected.remove(failed)
        require(len(arms) == len(expected) and set(map(identity, arms)) == expected, "arm coverage")
    return groups


def identity(arm):
    return arm["repetition"], arm["unrelated_pairs"], arm["results"]


def prefix_bytes(directory):
    # The fixture bucket is native- plus 32 hex digits. Each slash uses three bytes.
    path = "ms106-v1/native-" + "a" * 32 + "/" + directory + "/"
    return len("&prefix=" + quote(path, safe=""))


# Test the seven-prefix plan against bytes independently of the eight-count fit.
SWEEP_EXTRA = sum(prefix_bytes(d) for d in
                  ("manifest", "manifest", "wal", "wal", "compactions", "compacted", "compactions"))


def upstream(row, prefix):
    op = row[prefix + "operations"]["LIST"]
    n = op["requests"]
    require(n == op["success"] and op["statuses"] == {"200": n} and not op["failed"] and not op["lost"],
            "unsuccessful LIST")
    return n


def wire(row, prefix):
    op = row[prefix + "worker_proxy_http"]["LIST"]
    require(not op["incomplete"] and op["response_bytes"] > 0, "incomplete LIST")
    return op["requests"], op["request_bytes"], op["response_bytes"]


def explain(total, fixed_roots, pages, request_bytes, root_bytes, handlers):
    """Historical single-page hypothesis only. Bound the upstream surplus by active handlers."""
    gap = total - pages
    require(0 <= gap <= handlers, "unsupported phase difference")
    sweeps, remainder = divmod(request_bytes - pages * root_bytes, SWEEP_EXTRA)
    require(sweeps >= 0 and remainder == 0, "unexplained LIST request bytes")
    require(pages - 7 * sweeps >= 0 and fixed_roots + 8 * sweeps == total,
            "wire and upstream LIST models disagree")
    return sweeps, gap


def replay(groups):
    # The plain cold update has a single admission and no retry stats.
    plain = groups["http-byte-comparison"][0]
    pages, root_bytes, _ = wire(plain, "cold_check_and_update_")
    require(pages == 1 and root_bytes > 0, "missing root calibration")
    print("Root bytes", root_bytes, "seven-prefix excess", SWEEP_EXTRA)
    pairs, combined, arm_totals, gaps = Counter(), Counter(), Counter(), []
    for name, arms in groups.items():
        measured = name in ("http-byte-comparison", "retry")
        totals = Counter()
        for arm in arms:
            require(not arm["transport_failures"] and arm["transactions"] == 288, "invalid arm")
            require([w["window"] for w in arm["windows"]] == [0, 1, 2], "window positions")
            last = arm["state_counters_start"]["cut"]
            arm_total = 0
            for w in arm["windows"]:
                i = w["window"]
                changes = [row[0] for row in w["event_receipt_monotonic_ns"]]
                require(len(changes) == 96 and changes == sorted(set(changes)) and changes[0] > last
                        and changes == [row[0] for row in w["source_clock_samples"]]
                        and changes[-1] == w["settled"]["cut"], "unverified changes")
                last = changes[-1]
                steady, admin = upstream(w, ""), upstream(w, "admin_")
                pairs[i, steady, admin] += 1
                combined[i, steady + admin] += 1
                arm_total += steady + admin
                phases = (("", steady, len(changes) + 1), ("admin_", admin, 0))
                for phase, (prefix, count, fixed) in enumerate(phases):
                    sweeps, rem = divmod(count - fixed, 8)
                    require(rem == 0 and sweeps >= 2 * phase, "unexplained LIST count")
                    totals["upstream"] += count
                    if measured:
                        # Handler counts include idle connections. They only bound the gap.
                        n, sent, received = wire(w, prefix)
                        inferred, gap = explain(count, fixed, n, sent, root_bytes,
                                                w["http_phase_boundary_handler_iterations"][phase + 1])
                        require(inferred == sweeps, "sweep disagreement")
                        if gap:
                            gaps.append((name, identity(arm), i, prefix, gap, sent, n))
                        totals.update(pages=n, sent=sent, received=received, sweeps=sweeps,
                                      periodic=sweeps - 2 * phase, explicit=2 * phase,
                                      admissions=0 if phase else len(changes), stats=1 + phase)
            arm_totals[arm_total] += 1
            if measured:
                cold = (("cold_recovery_", 13), ("cold_check_and_update_", 1 + int(name == "retry")))
                for prefix, expected in cold:
                    n, sent, _ = wire(arm, prefix)
                    require(n == upstream(arm, prefix) == expected, "cold LIST mismatch")
                    if prefix == "cold_recovery_":
                        require(sent - n * root_bytes == 787, "cold recovery byte drift")
                        totals["recovery_excess"] += sent - n * root_bytes
                    else:
                        require(sent == n * root_bytes, "cold root mismatch")
        print(name, dict(totals))
    print("Window, steady, admin", sorted(pairs.items()))
    print("Window, steady + admin", sorted(combined.items()))
    print("Three-window totals", sorted(arm_totals.items()))
    print("Upstream less wire, request bytes and pages", gaps)
    return pairs, arm_totals, gaps


if __name__ == "__main__":
    replay(archives(Path(__file__).resolve().parent))

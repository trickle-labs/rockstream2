"""Replay the MS-148 component receipt. Pass the unedited --nocapture log.

The product owns the selected state. This observer only derives the expected
offer, SQL bag, physical keys and debit, and checks the ordered observations.
"""
import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

MIB = 1 << 20
MAX64 = (1 << 64) - 1
SOURCE = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1"
HEAD = b"0head"
DOMAINS = {"manifest", "compactions", "sorted_run", "writer_epoch", "compactor_epoch",
           "sequence", "wal"}
TELEMETRY_EVENTS = ("ready", "complete", "stop", "resumed", "settled", "released", "refused", "duplicate", "retried")
STATS_EVENTS = ("monitor", "monitor_failed", "stop", "released", "closed", "settled", "final")
# On these abundant histories service may spend only above both fresh horizons.
FRESH = {"manifest": 8_838, "compactions": 7_911, "sorted_run": 8_019,
         "wal": 305, "sequence": 257 * 1_185 + 29}
WINDOWS_TEST = b"test native::online::tests::ms147::recovery::windows::ms148_windows "


# This fixture has no ownerless fences or manifest gaps. An exclusive
# drain replaces 896 by 709 before reopening. In each row the prior verified
# tail fixes (new tail, active writer, successor writer, active compactor,
# successor compactor). Opening consumes one epoch in each active grant.
# Low rounds fund 3 writer epochs and 1 compactor epoch per round.
EPOCH_GRANTS = {
    None: (1080, 143, 123, 53, 47),
    1080: (896, 107, 105, 37, 37),
    709: (392, 20, 81, 6, 27),
    392: (328, 17, 63, 5, 21),
    328: (264, 14, 48, 4, 16),
    264: (200, 11, 36, 3, 12),
    200: (136, 8, 27, 2, 9),
    136: (72, 26, 105, 8, 35),
    72: (392, 23, 81, 7, 27),
}


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def unique(pairs):
    obj = dict(pairs)
    require(len(pairs) == len(obj), "duplicate field")
    return obj


def invalid(number):
    raise ValueError(f"non-integer {number}")


def events(path, digest=None):
    with path.open("rb") as stream:
        yield from parse_log(iter(lambda: stream.readline(MIB + 1), b""), digest)


def parse_log(lines, digest=None):
    total = size = count = results = tests = 0
    for line in lines:
        if digest is not None:
            digest.update(line)
        total += len(line)
        require(len(line) <= MIB and line.endswith(b"\n") and total <= 68*MIB,
                "oversize or truncated log")
        if line.startswith(b"{"):
            count += 1
            size += len(line)
            require(not tests and count <= 100_000 and size <= 64*MIB, "trace cap or late event")
            yield json.loads(line, object_pairs_hook=unique, parse_float=invalid,
                             parse_constant=invalid)
        elif line.startswith(b"test result: "):
            require(tests == 1 and line.startswith(b"test result: ok. 1 passed; 0 failed;"),
                    "test failed or missing")
            results += 1
        elif line == WINDOWS_TEST + b"has been running for over 60 seconds\n":
            continue
        elif line.startswith(b"test native::"):
            require(line == WINDOWS_TEST + b"... ok\n", "wrong test")
            tests += 1
        elif line.strip():
            require(line.strip().startswith((b"Compiling ", b"Finished ", b"Running ",
                    b"Blocking ", b"running 1 test", b"DRAIN ")), "unexpected output")
    require((tests, results) == (1, 1), "incomplete test summary")


def order(cut):
    return [101, 1 if cut % 32 else 2, 200 if cut % 2 else 300]


def receipt(cut):
    if cut == 1:
        return [1, 0, []]
    return [cut, cut, [{"old": {"O": order(cut-1)}, "new": {"O": order(cut)}}]]


def sales(cut):
    _, customer, cents = order(cut)
    north, south = (cents, 0) if customer == 1 else (0, cents)
    return [["North", 2 if north else 1, str(2000+north)],
            ["South", 2 if south else 1, str(700+south)]]


def exposure(d):
    sample = d["observation"]
    effective = []
    for size, sent, confirmed in zip(sample["size"], sample["dispatched"], sample["confirmed"]):
        require(0 <= confirmed <= sent and size > 0, "exposure sample")
        effective.append(size+sent-confirmed)
    require(sample["effective"] == effective, "exposure arithmetic")
    return effective


def number(value):
    return value.to_bytes(8, "big")


def created(ulid):
    if not ulid:
        return 0
    alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    return sum(alphabet.index(c) << (5*(9-i)) for i, c in enumerate(ulid[:10]))


def summary(values):
    times = sorted(values)
    return {"n": len(times), "p50": times[(len(times)-1)//2],
            "p95": times[(95*len(times)-1)//100], "max": times[-1], "total": sum(times)}


class Replay:
    def __init__(self, rows, n, arm, mode):
        self.rows = iter(rows)
        self.next = next(self.rows, None)
        self.n = n
        self.client = arm == "lifecycle"
        self.resume = mode == "resume-limit"
        self.supervised = mode != "uninterrupted" and not self.resume
        self.loss = {"replay1": 1, "replay3": 3, "replay-check": 2, "replay-check3": 3}.get(mode)
        self.short = mode in ("preflight", "replay-check", "replay-check3")
        require(not self.loss or (not self.client and (self.short or n == 1024)), "replay arm")
        self.sources = [b"C"+number(k) for k in (1, 2, *range(9, n+4))]
        self.sources += [b"O"+number(k) for k in range(101, 104)]
        rows = [{"C": [1, "North"]}, {"C": [2, "South"]}]
        rows += [{"C": [k, f"R{k:031}"]} for k in range(9, n+4)]
        rows += [{"O": order(1)}, {"O": [102, 1, 2000]}, {"O": [103, 2, 700]}]
        self.images = rows
        self.binding = None
        self.startup = (0, 8192)
        self.parent_tail = self.first_due_poll = None
        self.failed_base = self.puts_base = [0, 0]
        self.prior_puts = {"confirmed": [0, 0], "dispatched": [0, 0]}
        self.source_bytes = sum(9+len(json.dumps(r, separators=(",", ":"))) for r in rows)
        self.i = self.us = self.seq = self.debits = self.episode = self.sequence_spent = 0
        self.last_complete = self.generation = self.request = self.slot = 0
        self.window = self.cut = self.wal = self.epoch = self.stock = 1
        self.left = 8192
        self.last_stats = None
        self.last_ids = {}
        self.margin = {}
        self.live = {}
        self.charged = set()
        self.fences = {1}
        self.charges = Counter()
        self.counts = Counter()
        self.times = defaultdict(list)
        self.crossings = []
        self.service_start = None
        self.refusal = None
        self.previous_debt = set()
        self.max_settled = [0, 0]
        self.attempts = self.successor_puts = self.total_attempts = 0
        self.ordinary_debits = self.peak_kernel = 0
        self.retired = {}
        self.historical = True
        self.returns = []
        self.max_work = self.max_heads = self.max_versions = 0
        self.min_left = 8192
        require(self.take("start") == {"n": n, "arm": arm, "mode": mode}, "wrong fixture")

    def at(self, event, reason=None):
        return (self.next and self.next["event"] == event and
                (reason is None or self.next["data"]["reason"] == reason))

    def take(self, event):
        self.i += 1
        if not self.at(event):
            found = self.next["event"] if self.next else "end of log"
            if found == "final":
                found = f"early final {self.next['data']['result']!r}"
            raise ValueError(f"expected {event}, got {found}")
        r = self.next
        self.next = next(self.rows, None)
        require(set(r) == {"event", "data", "us", "i", "cut", "window", "episode",
                           "debits", "seq", "left"}, "event fields")
        for k in ("i", "cut", "window", "episode", "debits", "seq", "left"):
            require(type(r[k]) is int and r[k] == getattr(self, k), f"{event} {self.i} {k}")
        require(self.us <= r["us"] <= (120 if self.short else 5400)*1_000_000, "clock")
        self.us = r["us"]
        if event in ("ready", "resumed", "monitor"):
            self.last_monitor = self.us
        self.counts[event] += 1
        d = r["data"]
        require(("telemetry" in d) == (event in TELEMETRY_EVENTS), f"{event} telemetry")
        require(("stats" in d) == (event in STATS_EVENTS), f"{event} stats")
        if event in TELEMETRY_EVENTS:
            published = event == "complete" or (event == "refused" and d["action"] == "ack")
            self.telemetry(d["telemetry"], published)
            if self.resume and self.epoch == 1:
                budget = d["telemetry"]["budget"]
                for k, prior in self.prior_puts.items():
                    current = budget[k]
                    require(len(current) == 2 and all(type(b) is int and a <= b
                            for a, b in zip(prior, current)), "first writer PUT regression")
                    self.prior_puts[k] = current
                require(all(a <= b for a, b in zip(budget["confirmed"], budget["dispatched"])),
                        "first writer confirmations")
        if event in STATS_EVENTS:
            stats = d["stats"]
            pairs = ("peak", "puts", "deletes", "failed")
            require(all(len(stats[k]) == 2 for k in pairs), "store counters")
            vector = [*stats["peak"], *stats["puts"], *stats["deletes"], *stats["failed"],
                      stats["gets"], stats["lists"], stats["sst_deletes"]]
            require(all(type(x) is int and x >= 0 for x in vector)
                    and all(f <= p for f, p in zip(stats["failed"], stats["puts"]))
                    and stats["sst_deletes"] <= stats["deletes"][0]
                    and stats["peak"][0] < 2560 and stats["peak"][1] < 256*MIB, "store cap")
            if self.last_stats:
                require(all(x >= y for x, y in zip(vector, self.last_stats)), "store regression")
            self.last_stats = vector
        if event in ("settled", "released"):
            budget = d["telemetry"]["budget"]
            stats = d["stats"]
            for i in (0, 1):
                require(stats["puts"][i]-self.puts_base[i] == budget["dispatched"][i] and
                        stats["failed"][i]-self.failed_base[i] ==
                        budget["dispatched"][i]-budget["confirmed"][i], "PUT reconciliation")
        return d

    def results(self, d, cold=False):
        cut = self.cut
        self.images[-3] = {"O": order(cut)}
        if cold:
            require(d["lineage"] == {
                "source": SOURCE, "mapping": 1, "sequence": cut, "cut": cut, "floor": cut,
                "receipt": receipt(cut), "images": self.images, "gap": None, "gaps": [],
                "orders_source": SOURCE, "r3_source": SOURCE}, "recovered source")
        rows = sales(cut)
        counts = [[r, n] for r, n, _ in rows]
        sums = [[r, x] for r, _, x in rows]
        paired = [[k, x, x] for k, _, x in (row["O"] for row in self.images[-3:])]
        bags = {"sales": rows, "orders": paired, "r2": counts, "r3": sums, "r4": counts, "r5": sums}
        expected = {}
        for name, bag in bags.items():
            result = {"source": SOURCE, "cut": cut, "rows": bag, "definition": 1, "status": "active"}
            if name in ("orders", "r3"):
                result.update(error_code=None, failed=None)
            expected[name] = result
        expected["view"] = {"cut": cut, "sequence": cut, "generation": self.generation,
            "scale": 2, "plan": "indexed", "query": 4, "types": ["text"],
            "rows": [[["North"], 1], [["South"], 1]]} if self.generation else {"error": "absent"}
        require(d["results"] == expected, "observed result")

    def delivery(self, snapshot):
        d = self.take("delivery")
        if snapshot:
            require(d["binding"] != self.binding and re.fullmatch(r"v1\.sales\.[0-9a-f]{64}", d["binding"]),
                    "registration binding")
            self.binding = d["binding"]
        weights = Counter(map(tuple, sales(self.cut)))
        if not snapshot:
            weights.subtract(map(tuple, sales(self.cut-1)))
        delta = [[*k, n] for k, n in sorted(weights.items()) if n]
        frames = []
        for i, kind in enumerate(("begin", "rows", "end")):
            frames.append({"kind": kind, "ordinal": i, "cut": self.cut, "sequence": self.cut,
                "snapshot": snapshot, "binding": self.binding, "xid": 0 if self.cut == 1 else self.cut,
                "rows": delta if i == 1 else [], "member": "sales" if i == 1 else None, "last": i == 1})
        require(d == {"frames": frames, "generation": self.slot, "binding": self.binding}, "delivery frames")

    def telemetry(self, t, published):
        require((t["epoch"], t["remaining"]) == (self.epoch, self.left), "writer balance")
        require((t["startup_manifest"], t["startup_remaining"]) == self.startup, "startup sample")
        budget = t["budget"]
        raw = budget["remaining"]
        active = budget["spendable"]
        floor = budget["successor"]
        require(set(raw) == set(active) == set(floor) == DOMAINS and
                budget["terminal_wal"] is None, "identifier domains")
        for k in raw:
            require(all(type(v[k]) is int for v in (raw, active, floor)) and
                    0 <= active[k] and 0 <= floor[k] and
                    raw[k] - active[k] >= max(floor[k], 2*FRESH.get(k, 0)) and
                    raw[k] <= self.last_ids.get(k, (1 << 32)-1 if k == "sorted_run" else MAX64),
                    f"{k} reserve")
            self.margin[k] = min(self.margin.get(k, MAX64), raw[k]-floor[k])
        for key, used in (("wal", self.wal+128), ("sequence", self.sequence_spent),
                          ("writer_epoch", self.epoch), ("compactor_epoch", self.stock)):
            require(raw[key] == MAX64-used, f"physical {key} at {self.i}")
        require(self.attempts <= budget["attempts"] and
                self.successor_puts <= budget["successor_puts"] <= budget["attempts"],
                "attempt regression")
        self.attempts, self.successor_puts = budget["attempts"], budget["successor_puts"]
        for key, caps in (("work", [4096, 111, 6*MIB]), ("control", [4096, 8, MIB])):
            require(len(budget[key]) == 3 and all(0 <= used <= limit
                    for used, limit in zip(budget[key], caps)), "pool")
        self.last_ids = raw
        self.active = active
        self.tail = budget["ready_tail"]
        require((self.tail, active["writer_epoch"], floor["writer_epoch"],
                 active["compactor_epoch"], floor["compactor_epoch"]) ==
                EPOCH_GRANTS.get(self.parent_tail), "writer epoch grants")
        data = t["data"]
        old, new = order(self.cut-1), order(self.cut)
        require(data["rows"] == self.n and data["bytes"] == self.source_bytes and
                data["receipt"] == receipt(self.cut),
                "source receipt")
        if published:
            delta = int(old[1] != new[1])
            require((data["wal_rows"], data["batch_rows"]) == (4+delta, 6+2*delta), "data rows")

    def write(self, kind, op=None):
        keys = [HEAD]
        labels = {"head": 1}
        if kind == "seed":
            keys += [*self.sources, b"catalog", b"owner", b"SNorth", b"SSouth"]
            keys += [b"P"+number(k) for k in range(101, 104)]
            labels.update(customer=self.n-3, order=3, paired=3, sales=2, catalog=1, owner=1)
        elif kind == "owner":
            keys, labels = [b"owner"], {"owner": 1}
        elif kind == "data":
            require(self.left >= 129, "ordinary projection")
            self.cut += 1
            keys += [b"O"+number(101), b"P"+number(101), b"SNorth"]
            if order(self.cut)[1] != order(self.cut-1)[1]:
                keys.append(b"SSouth")
            labels.update(order=1, paired=1, sales=len(keys)-3)
            self.debits += len(keys)
            self.ordinary_debits += len(keys)
        elif kind in ("build", "activate", "cancel"):
            if kind == "build":
                require(self.left >= 2*self.n+781, "build projection")
            keys += [b"B"+number(op)+k for k in self.sources]
            labels["build" if kind == "build" else "retire"] = self.n
        if kind in ("register", "ack", "unsubscribe"):
            self.request += 1
        self.seq += 1
        self.wal += 1
        self.sequence_spent += 2*labels["sales"]+4 if kind == "data" else len(keys)
        for k in keys:
            if k != b"owner":
                self.charged.add((self.seq, k))
                self.left -= 1
                if not k.startswith(b"B"):
                    self.live[k] = self.seq
                elif kind != "build":
                    self.retired[k] = self.seq
        require(0 <= self.left == 8192-len(self.charged), "overdraft")
        self.min_left = min(self.min_left, self.left)
        self.charges.update(labels)
        d = self.take(kind)
        require(d["charges"] == labels and d["keys"] == [list(k) for k in sorted(keys)] and
                (d["wal"], d["epoch"]) == (self.wal, self.epoch), f"WAL {self.seq}")
        self.size = d["store"]
        require(0 < self.size[0] < 2560 and 0 < self.size[1] < 256*MIB, "write inventory")

    def inventory(self, files, manifest):
        paths = set()
        for key, size in files.items():
            path = key.removeprefix("ms147-v1/test/")
            require(path != key and re.fullmatch(
                r"(manifest/\d{20}\.manifest|compactions/\d{20}\.compactions|wal/\d{20}\.sst|"
                r"compacted/[0-9A-HJKMNP-TV-Z]{26}\.sst|gc/(manifest|compactions)\.boundary)",
                path) and 0 <= size <= 2*MIB, "object")
            fence = path.startswith("wal/") and int(path[4:24]) in self.fences
            require(fence == (size == 0), "non-fence empty WAL")
            paths.add(path)
        self.size = [len(files), sum(files.values())]
        peak, puts, deletes = self.last_stats[:2], self.last_stats[2:4], self.last_stats[4:6]
        for value, maximum, sent, removed in zip(self.size, peak, puts, deletes):
            # A successful boundary overwrite is not a separate delete.
            require(value <= min(maximum, sent-removed), "physical accounting")
        require(max(int(p[9:29]) for p in paths if p.startswith("manifest/")) == manifest,
                "manifest revision")
        return paths

    def metadata(self, paths, stats):
        # Failed PUTs can consume revision IDs without selecting new objects.
        manifest = max(int(p[9:29]) for p in paths if p.startswith("manifest/"))
        jobs = max(int(p[12:32]) for p in paths if p.startswith("compactions/"))
        excess = [MAX64-self.last_ids[k]-revision for k, revision in
                  (("manifest", manifest), ("compactions", jobs))]
        require(min(excess) >= 0 and sum(excess) <= stats["failed"][0]-self.failed_base[0],
                "metadata debits")
        return manifest, jobs

    def closed(self, interrupted=False, released=None):
        d = self.take("closed")
        paths = self.inventory(d["inventory"], d["manifest"])
        if released is not None:  # A subsequent drain has its own write budget.
            require(released["stats"] == d["stats"], "store changed after release")
            self.metadata(paths, d["stats"])
        self.parent_tail = d["tail"]
        files = d["files"]
        require(1 <= files <= 4 if interrupted else files == 0, "wrong interruption suffix")
        suffix = []
        for distance in reversed(range(files)):
            wal, seq = self.wal-distance, self.seq-distance
            keys = [list(k) for s, k in sorted(self.charged) if s == seq]
            require(f"wal/{wal:020}.sst" in paths and len(keys) in (4, 5), "missing replay WAL")
            suffix.append([wal, seq, keys])
        require(d.get("suffix", []) == suffix, "replay WAL")

        chosen = [(seq, bytes(k)) for seq, k in d["survivors"]]
        self.max_versions = max(self.max_versions, len(chosen))
        self.max_heads = max(self.max_heads, d["heads"])
        require((d["handles"], d["epoch"], d["replay_after"]) ==
                (3, self.epoch, self.wal-files) and 0 <= d["l0"] <= 8 and d["runs"] in (0, 1),
                "custody or suffix")
        require(chosen == sorted(set(chosen)) and self.charged.issuperset(chosen)
                and set(chosen).issuperset((seq, k) for k, seq in self.live.items())
                and len(chosen) == d["selected"] == 8192-d["verified"]
                and sum(k == HEAD for _, k in chosen)-files == d["heads"] <= 128
                and set(chosen).issuperset((s, bytes(k)) for _, s, keys in suffix for k in keys),
                "survivors")
        self.startup = d["manifest"], d["verified"]
        self.failed_base = d["stats"]["failed"]
        self.puts_base = d["stats"]["puts"]
        self.charged = set(chosen)
        require(all((self.retired[k], k) in self.charged for _, k in chosen if k.startswith(b"B")),
                "missing retirement")
        self.retired = {k: seq for k, seq in self.retired.items() if (seq, k) in self.charged}
        return d

    def close(self, interrupted=False):
        released = self.take("released")
        require(released["us"] <= 12_000_000, "close deadline")
        self.total_attempts += self.attempts
        self.attempts = self.successor_puts = 0
        d = self.closed(interrupted, released)
        require(d["tail"] == self.tail, "continuation")
        return d

    def settle(self, reason):
        require((self.supervised or (self.resume and reason == "reopen"))
                and self.at("pause", reason), "missing or unauthorized pause")
        earliest = self.us
        objects, size = exposure(self.take("pause"))
        pause = self.us
        if reason == "pressure":
            require(objects >= 384 or size >= 80*MIB, "pressure trigger")
        elif reason == "prebuild":
            require(objects > (18 if self.short else 60) or size >= 28*MIB, "prebuild trigger")
        polls = 0
        while self.at("monitor", reason):
            since = self.us
            polls += 1
            d = self.take("monitor")
            require(d["pass"] == polls <= 6 and self.us-since >= 1_000_000, "monitor cadence")
        d = self.take("settled")
        require(polls >= 3 and d["reason"] == reason and
                polls*1_000_000 <= d["us"] <= 12_000_000 and
                d["us"] <= self.us-earliest+1 and self.us-pause <= 12_000_000,
                "settlement")
        self.times[reason].append(d["us"])
        r = d["refs"]
        head, gc, inv = r["head"], r["gc"], r["inventory"]
        paths = self.inventory(d["files"], head["id"])
        sample = d["observation"]
        require(d["failed_at_open"] == self.failed_base and sample["size"] == self.size and
                all(sample[k] == d["telemetry"]["budget"][k] for k in ("dispatched", "confirmed")),
                "unstable exposure")
        self.size = exposure(d)
        objects, size = self.size
        require(objects <= 64 and size <= 8*MIB and
                d["historical"] is (objects < 18 and size < 13 << 18) and d["eligible"] == []
                and head["checkpoints"] == r["protected"] == [], "settled debt")
        self.historical &= d["historical"]
        self.max_settled = [max(x, y) for x, y in zip(self.max_settled, self.size)]
        manifest, jobs = self.metadata(paths, d["stats"])
        runs = [run["id"] for run in head["compacted"]]
        runs.extend(j["destination"] for j in gc["compactions"] if j["destination"] is not None)
        require(r.get("highwaters") == {
            "manifest_revision": manifest, "compactions_revision": jobs,
            "writer_epoch": self.epoch, "compactor_epoch": self.stock, "wal_id": self.wal,
            "sequence_row": self.seq, "sorted_run_id": max(runs, default=0)
        } and gc["compactions_compactor_epoch"] <= head["compactor_epoch"] == self.stock
            and jobs == inv["compactions_revision"], "settled highwaters")
        replay = head["replay_after_wal_id"]
        require(self.left <= r["verified_remaining"] <= 8192-len(self.live)
                and head["writer_epoch"] == self.epoch and head["id"] == inv["manifest_revision"]
                and inv["last_wal_id"] == self.wal and gc["compactions_revision"] == inv["compactions_revision"]
                and 0 <= self.wal-replay == inv["verified_suffix_files"] <= 64, "settled selection")
        views = list(head["l0"])
        for run in head["compacted"]:
            views.extend(run["sst_views"])
        selected = {f"compacted/{v['sst']['id']}.sst" for v in views}
        selected.update(f"wal/{k:020}.sst" for k in range(replay, self.wal+1))
        selected.update(f"{k}/{inv[k+'_revision']:020}.{k}" for k in ("manifest", "compactions"))
        require(selected <= paths, "missing referenced file")
        # No wall-clock sample in this event. The latest observed ULID supplies
        # a lower bound for age. The Rust observer checks real age and mtimes.
        l0 = [v["sst"]["id"] for v in head["l0"]]
        newest = max(map(created, l0), default=created(head["last_compacted_l0_sst_view_id"]))
        low = min((created(job["id"]) for job in gc["compactions"]), default=0)
        require(l0 == gc["l0_ids"] and newest == gc["newest_l0_ms"]
                and low == gc["compaction_low_watermark_ms"] and gc["min_age_ms"] == 1000,
                "GC watermark")
        created_ms = {p: created(p[10:36]) for p in paths if p.startswith("compacted/")}
        cutoff = min(newest, low, max(created_ms.values(), default=0)-1000)
        require(all(p in selected or age >= cutoff for p, age in created_ms.items()),
                "eligible retired SST")
        return head["last_compacted_l0_sst_view_id"], paths-selected

    def service(self, reason, build):
        self.episode += 1
        retry = self.resume and self.episode == 1 and reason in ("data", "ack")
        require((self.supervised or retry) and self.episode <= 24 and self.service_start is None,
                "episode")
        stop = self.take("stop")
        self.service_start = self.us
        require(stop["reason"] == reason and stop["offered"] == self.cut+int(reason != "ack"), "lost offer")
        if retry:
            sample, stats = self.refusal["observation"], stop["stats"]
            for i in (0, 1):
                require(sample["size"][i] <= stats["peak"][i] and
                        sample["confirmed"][i] <= stats["puts"][i] - stats["failed"][i],
                        "first limit inventory")
        interrupted = reason == "interruption"
        closed = self.close(interrupted)
        verified = closed["verified"]
        if closed["continuation"] == "High" or closed["tail"] == 896:
            self.seq += 1
            self.epoch += 1
            drain = self.take("drain")
            require(0 < drain["work"] <= 2_000_000_000 and drain["us"] <= 12_000_000,
                    "drain bounds")
            self.max_work = max(self.max_work, drain["work"])
            self.times["drain"].append(drain["us"])
            # Only the suffix can lose overwritten versions in the replay flush.
            prefix = {(s, k) for s, k in self.charged if s <= self.seq-1-closed["files"]}
            verified = self.closed()["verified"]
            require(prefix <= self.charged, "drain lost selected versions")
        opened = self.take("opened")
        self.stock += 1
        self.epoch += 1
        self.wal += 1  # stock writer fence
        self.fences.add(self.wal)
        self.left = verified
        self.sequence_spent = self.seq
        self.last_ids = {}
        self.write("owner")
        resumed = self.take("resumed")
        self.results(resumed, cold=True)
        require(resumed["build"] is bool(build) and self.left >= (2*self.n+781 if build else 129)
                and 0 <= resumed["restore_us"] <= 12_000_000, "next projection or restore")
        require(opened["epoch"] == self.epoch and 0 < opened["work"] <= resumed["work"]
                and resumed["work"] + resumed["retry"] <= resumed["work_cap"] == 2_000_000_000
                and resumed["retry"] == 210_773_846 and 0 < opened["us"] <= 12_000_000
                and opened["us"] <= resumed["open_us"] <= 20_000_000, "recovery bounds")
        self.returns.append({"reason": reason, "cut": self.cut, "stop_us": self.service_start,
                             "work": resumed["work"], "before": stop["telemetry"]["remaining"],
                             "after": self.left, "tail": self.tail})
        if interrupted:
            self.returns[-1].update(files=closed["files"], before_drain=closed["verified"],
                                    first_read_us=self.us-self.service_start)
            duplicate = self.take("duplicate")
            self.results(duplicate, cold=True)
            data = duplicate["telemetry"]["data"]
            require(data["wal_rows"] == data["batch_rows"] == 0, "duplicate publication")
        self.times["open"].append(resumed["open_us"])
        self.max_work = max(self.max_work, resumed["work"])
        return self.settle("reopen")

    def registration(self):
        if self.slot:
            if not self.at("unsubscribe"):
                require(self.us - self.registered < (6 if self.short else 30)*1_000_000,
                        "late rotation")
                return
            self.write("unsubscribe")
            require(5_000_000 <= self.us-self.before_register < 60_000_000, "lease")
        else:
            self.write("grant")
        self.before_register = self.us
        self.write("register")
        self.registered = self.us
        self.slot += 1
        self.delivery(True)
        self.write("ack")
        require(self.take("client") == {"stale": self.slot-1, "generation": self.slot,
                                        "request": self.request}, "client generation")

    def lifecycle(self, phase):
        if self.at("pause", "prebuild"):
            self.settle("prebuild")
        op = 4*(self.window-1)+phase+1
        if phase == 2:
            self.write("drop")
            op += 1
        if self.at("refused"):
            return self.refused("build")
        self.write("build", op)
        if phase == 1:
            self.write("cancel", op)
        else:
            self.write("activate", op)
            self.generation = op
        d = self.take("lifecycle")
        require((d["phase"], d["op"], d["generation"]) == (phase, op, self.generation)
                and 0 < d["us"] < 20_000_000, "lifecycle")
        self.times["lifecycle"].append(d["us"])

    def refused(self, action, *, monitor_failed=False):
        d = self.take("refused")
        if self.resume and action == "data":
            require(d["monitor_failed"] is monitor_failed, "refusal stage")
        error = d["error"]
        offered = self.cut + int(action != "ack")
        require(not self.supervised and self.refusal is None and d["action"] == action
                and d.get("offered", offered) == offered, "unexpected refusal")
        if self.resume:
            require(action in ("data", "ack") and d["offered"] == offered and d["wal"] == self.wal,
                    "first limit WAL")
            require(self.last_complete <= d["offered_us"] <= self.us, "first limit offer")
            objects, size = exposure(d)
            sample, budget = d["observation"], d["telemetry"]["budget"]
            # Exposure samples confirmations before inventory and dispatches
            # afterwards. Require a stable sample at refusal. The monotone
            # first-writer budgets then also supply both lower bounds.
            require(all(sample[k] == budget[k] for k in ("confirmed", "dispatched"))
                    and all(len(sample[k]) == 2 and all(type(v) is int for v in sample[k])
                            for k in ("size", "effective", "confirmed", "dispatched")),
                    "first limit exposure")
            if error == "storage pressure":
                require(objects >= 1536 or size >= 160*MIB, "missing pressure")
        cause = error
        if action == "build":
            require(error == "build admission", "wrong build refusal")
            denial = d["telemetry"]["budget"]["pending_denial"]
            if self.left < 2*self.n+781:
                require(denial is None, "pending dispatch after version stop")
                cause = "build version reserve"
            else:
                # At this cut the client has fully acknowledged the publication.
                # Reject a generic command refusal with no pending ledger witness.
                require(denial is not None, "unexplained Build refusal")
                objects, size, replay, sequence_funded = denial
                if not sequence_funded:
                    cause = "pending sequence reserve"
                elif replay > 51:
                    cause = "pending WAL suffix"
                elif objects > 134 or size >= 28*MIB:
                    cause = "pending storage pressure"
                else:
                    cause = "pending identifier reserve"
        elif action == "ack":
            require(self.resume and self.client and error == "storage pressure", "wrong Ack refusal")
        else:
            require(d["offered"] == self.cut+1, "refusal cut")
            require((error == "MS-147 recovery version reserve" and self.left < 129)
                    or (error == "MS-147 WAL identifier reserve" and self.active["wal"] == 0)
                    or (error == "MS-147 sequence identifier reserve" and self.active["sequence"] < 129)
                    or error == "storage pressure", "wrong data refusal")
        self.refusal = {"action": action, "error": error, "cause": cause,
                        "denied_pending": d["telemetry"]["budget"].get("pending_denial"), "offered": offered,
                        "left": self.left, "last_size": self.size, "debits": self.debits}
        if self.resume:
            self.refusal.update(cut=self.cut, wal=self.wal, seq=self.seq, offered_us=d["offered_us"],
                                observation=d["observation"], refused_us=self.us)
        return d

    def retry_ack(self, d):
        self.service("ack", False)
        require(self.take("cursor") == {"status": "Tail", "generation": self.slot,
                "request": self.request, "last": self.cut-1}, "recovered cursor")
        # No intervening client requests or new publication. Verify all three
        # frames from the prior cut and the original binding independently.
        self.delivery(False)
        self.write("ack")
        require(self.us-self.registered < 60_000_000, "expired retry")
        retried = self.take("retried")
        require((retried["client"], retried["request"]) ==
                (self.slot, self.request) == (d["client"], d["request"]), "retry identity")
        self.refusal.update(request=self.request, client=self.slot, retried_us=self.us)

    def update(self):
        # The fixture acknowledges immediately, never reaching lag-three grace.
        # The monitor clock is reset before its event is logged. The last log
        # therefore gives an upper bound on that reset, even across settlement.
        last, earliest = self.last_monitor, self.us
        poll = None
        if self.at("monitor_failed"):
            failure = self.take("monitor_failed")
            require(set(failure) == {"error", "stats"} and self.us-last >= 1_000_000
                    and failure["error"] == "storage pressure",
                    "unexpected monitor failure")
            d = self.refused("data", monitor_failed=True)
            require(d["error"] == failure["error"], "monitor refusal mismatch")
            self.refusal["stage"] = "monitor"
            return d
        if self.at("monitor"):
            require(set(self.take("monitor")) == {"size", "stats"}, "unpaired poll")
            poll = self.i
        else:
            require(self.us-last <= 1_000_000, "omitted due monitor")
        if self.at("refused"):
            return self.refused("data")
        self.write("data")
        data_us = self.us
        if self.client:
            self.delivery(False)
        retry_ack = self.resume and self.client and self.at("refused")
        if retry_ack:
            d = self.refused("ack")
        else:
            if self.client:
                self.write("ack")
                require(self.us-self.registered < 60_000_000, "expired delivery")
            d = self.take("complete")
        self.results(d)
        require((d["generation"], d["request"], d["client"]) ==
                (self.generation, self.request+int(retry_ack), self.slot), "result or delivery")
        require(len(d["kernel"]) == 2 and all(0 < k <= 1_500_000_000 for k in d["kernel"]),
                "kernel work")
        self.peak_kernel = max(self.peak_kernel, *d["kernel"])
        offer, blocked = d["offered_us"], d["blocked_us"]
        publish, elapsed = d["publish_us"], d["elapsed_us"]
        require(self.last_complete <= offer and 0 <= blocked and 0 < publish <= elapsed and
                offer+blocked+publish <= data_us+2 and offer+blocked+elapsed <= self.us+2,
                "update timestamps")
        # The independently truncated offer and blocked durations give a
        # lower bound on update entry. Do not infer a due poll from commit time.
        if offer+blocked-last > 1_000_000:
            require(poll is not None, "omitted due monitor")
            if self.first_due_poll is None:
                self.first_due_poll = poll
        if retry_ack:
            self.retry_ack(d)
            # Include close, cold recovery, settlement and the second delivery.
            elapsed = self.us-offer-blocked
        elif self.resume and self.service_start is not None:
            require(offer == self.refusal["offered_us"] and offer+blocked+2 >= earliest,
                    "changed retry offer")
        for key, value in (("blocked", blocked), ("publish", publish), ("elapsed", elapsed),
                           ("end_to_end", self.us-offer)):
            if self.resume and self.service_start is not None:
                self.refusal[key + "_us"] = value
            else:
                self.times[key].append(value)
        if self.service_start is not None:
            require(offer <= self.service_start, "late offer")
            self.times["downtime"].append(self.us-self.service_start)
            self.returns[-1]["complete_us"] = self.us
            self.service_start = None
        self.last_complete = self.us

    def crossing(self):
        reason = "interruption" if self.window == self.loss else "crossing"
        merge, unused = self.service(reason, self.client and not self.short and self.window < 3)
        d = self.take("crossing")
        previous = self.crossings[-1] if self.crossings else {"sst_deletes": 0, "merge": None}
        require(merge and merge == d["merge"] != previous["merge"] and
                previous["sst_deletes"] < d["sst_deletes"] == self.last_stats[-1], "retiring merge")
        debt = {k for k in unused if not k.startswith("gc/")}
        require(not debt.intersection(self.previous_debt), "prior window debt")
        self.previous_debt = debt
        self.crossings.append({**d, "cut": self.cut, "debits": self.debits, "size": self.size,
                               "settlement_us": self.times["reopen"][-1], "unused": len(debt)})
        self.window += 1
        self.debits = 0

    def run(self):
        self.write("seed")
        ready = self.take("ready")
        require(0 < ready["us"] < 20_000_000, "fresh activation deadline")
        self.results(ready, cold=True)
        offsets = (0, 48, 96) if self.short else (0, 2731, 5462)
        phase, end = 0, None
        for _ in range(30_000):
            build = self.client and end is None and phase < 3 and self.debits >= offsets[phase]
            if self.supervised and (self.left <= 1024 or
                    (build and self.left < 2*self.n+784+int(phase == 2)) or
                    self.active["wal"] < 8 or self.active["sequence"] < 135):
                self.service("projection", build)
            if self.at("pause", "pressure"):
                self.settle("pressure")
            if self.client:
                self.registration()
            if build:
                if self.lifecycle(phase):
                    break
                phase += 1
            if self.update() and not self.resume:
                break
            if self.resume and self.refusal and end is None:
                # A pre-publication refusal retries the same outstanding offer
                # as the first of 33. A refused Ack has already committed its cut.
                end = self.cut+33
                if self.refusal["action"] == "data":
                    self.service("data", False)
                    self.update()
            if self.cut == end:
                break
            if end is None and self.debits >= (128 if self.short else 8192):
                self.crossing()
                phase = 0
                if self.window-1 == (self.loss or (1 if self.short else 3)):
                    end = self.cut+(1 if self.short and not self.loss else 33)
        if self.resume:
            require(self.refusal and self.episode == 1 and self.cut == end and
                    self.counts["complete"] == self.cut-1-self.counts["retried"],
                    "missing first limit continuation")
        else:
            require((self.supervised and self.cut == end) or self.refusal, "unfinished arm")
        closed = self.close()
        result = "three windows" if self.supervised else "first limit"
        if self.loss:
            require(self.counts["duplicate"] == 1 and self.cut == self.crossings[-1]["cut"]+33,
                    "missing continuation")
            result = "cold replay"
        if self.short:
            result = "preflight"
        d = self.take("final")
        require(d["result"] == {"Ok": result} and self.next is None, "final result")
        require(d["stats"] == closed["stats"], "store changed after final close")
        downtime = sum(self.times.get("downtime", []))
        peak = d["stats"]["peak"]
        return {"ordinary_debits": self.ordinary_debits, "returns": self.returns,
                "writer_attempts": self.total_attempts, "peak_kernel": self.peak_kernel,
                "pressure_margin": [1536-peak[0], 160*MIB-peak[1]],
                "hard_margin": [2560-peak[0], 256*MIB-peak[1]],
                "all_historical": self.historical if self.supervised else None,
                "settlement_ratio_3_to_1": (self.crossings[2]["settlement_us"] /
                    self.crossings[0]["settlement_us"]) if len(self.crossings) == 3 else None,
                "updates_per_second": (self.cut-1)*1_000_000/self.us,
                "result": result, "updates": self.cut-1, "wall_us": self.us, "events": self.i,
                "counts": self.counts, "charges": self.charges, "crossings": self.crossings,
                "first_limit": self.refusal, "stats": d["stats"], "max_settled": self.max_settled,
                "min_version_balance": self.min_left, "max_selected": self.max_versions,
                "max_heads": self.max_heads, "min_id_headroom_over_successor": self.margin,
                "peak_recovery_work": self.max_work,
                "downtime_fraction": downtime/self.us if self.us else None,
                "times_us": {k: summary(v) for k, v in self.times.items()}}


def mutations(path, fixture, counts, due_poll=None):
    # Re-number omissions so the semantic checks must detect them without an index gap.
    cases = [("omit", event) for event in ("seed", "ready", "data", "complete", "delivery", "ack", "client",
             "build", "activate", "cancel", "drop", "lifecycle", "pause", "settled", "stop",
             "released", "closed", "drain", "opened", "owner", "resumed", "crossing",
             "refused", "duplicate", "cursor", "retried", "final") if counts.get(event)]
    if fixture[2] == "resume-limit":
        cases.extend([("refusal_wal", "refused"), ("refusal_cut", "refused"),
                      ("wrong_reason", "stop"), ("wrong_offer", "stop"),
                      ("regress_sample", "refused"), ("regress_budget", "refused"),
                      ("omit_last", "complete")])
        if counts.get("retried"):
            cases.extend([("no_pressure", "refused"), ("bad_request", "refused"),
                          ("stale", "refused"), ("debit", "refused"), ("work", "refused"),
                          ("bad_request", "cursor"), ("position", "cursor"),
                          ("omit_retry", "delivery"), ("binding_retry", "delivery"),
                          ("rows_retry", "delivery"), ("omit_retry", "ack"),
                          ("duplicate_retry", "ack"), ("bad_request", "retried")])
        else:
            cases.append(("changed_offer", "complete"))
            cases.append(("flip_stage", "refused"))
    if counts.get("duplicate"):
        cases.extend([("wal", "closed"), ("debit", "duplicate")])
    if counts.get("monitor_failed"):
        cases.extend((action, "monitor_failed") for action in
                     ("wrong_failure", "duplicate", "omit", "rename_poll"))
    cases.extend([("balance", "data"), ("key", "data"), ("stale", "complete"),
                  ("duplicate", "data"), ("work", "complete"), ("missing_head", "closed")])
    if counts.get("settled"):
        cases.extend([("debt", "settled"), ("exposure", "settled"), ("mapping", "resumed"),
                      ("restore", "resumed"), ("image", "resumed")])
    if counts.get("ack"):
        cases.extend([("reorder", "ack"), ("binding", "delivery"), ("member", "delivery"),
                      ("last", "delivery"), ("rows", "delivery")])

    cases.extend([("extra_puts", "final"), ("extra_get", "closed"),
                  ("debit_manifest", "released"), ("debit_compactions", "released"),
                  ("writer_epoch", "ready"), ("compactor_epoch", "complete")])
    if counts.get("resumed"):
        cases.append(("writer_epoch", "resumed"))
    if counts.get("settled"):
        cases.append(("late", "settled"))
    if due_poll is not None:
        cases.append(("omit_due", "monitor"))
    cases.extend(("missing_telemetry", event) for event in TELEMETRY_EVENTS if counts.get(event))
    cases.extend(("missing_stats", event) for event in STATS_EVENTS if counts.get(event))
    cases.extend(("reserve_"+domain, "complete") for domain in FRESH)
    if counts.get("settled"):
        if fixture[2] != "resume-limit":  # No preemptive service in this mode.
            cases.extend([("projection_wal", "complete"), ("projection_sequence", "complete")])
        for field in ("manifest_revision", "compactions_revision"):
            cases.extend([("missing_"+field, "settled"), ("wrong_"+field, "settled")])

    def corrupt(action, target):
        changed = False
        i = 0
        source = events(path)
        completed = 0
        for r in source:
            completed += int(r["event"] == "complete")
            if (r["event"] == target and not changed and
                    (action != "omit_last" or completed == counts["complete"]) and
                    (not (action.endswith("_retry") or action == "changed_offer") or r["episode"]) and
                    (action != "omit_due" or r["i"] == due_poll) and
                    (action != "wal" or r["data"]["files"])):
                changed = True
                d = r["data"]
                if action in ("omit", "omit_due", "omit_retry", "omit_last"):
                    continue
                if action == "refusal_wal":
                    d["wal"] += 1
                if action == "wrong_failure":
                    d["error"] = "maintenance deadline"
                if action == "rename_poll":
                    r["event"] = "monitor"
                if action == "flip_stage":
                    d["monitor_failed"] = not d["monitor_failed"]
                if action in ("refusal_cut", "wrong_offer"):
                    d["offered"] += 1
                if action == "wrong_reason":
                    d["reason"] = "data" if d["reason"] == "ack" else "ack"
                if action == "regress_sample":
                    d["observation"] = {"size": [1, 1], "confirmed": [0, 0],
                                        "dispatched": [1535, 0], "effective": [1536, 1]}
                if action == "regress_budget":
                    # Preserve exposure arithmetic and apparent stability.
                    for k in ("confirmed", "dispatched"):
                        d["observation"][k] = d["telemetry"]["budget"][k] = [0, 0]
                    d["observation"]["effective"] = d["observation"]["size"]
                if action == "no_pressure":
                    sample = d["observation"]
                    sample["size"] = sample["effective"] = [1, 1]
                    sample["confirmed"] = sample["dispatched"]
                if action == "bad_request":
                    d["request"] += 1
                if action == "position":
                    d["last"] += 1
                if action == "changed_offer":
                    d["offered_us"] += 1
                    d["blocked_us"] -= 1
                if action == "extra_puts":
                    d["stats"]["puts"][0] += 500_000
                if action == "extra_get":
                    d["stats"]["gets"] += 1
                if action.startswith("debit_"):
                    for k in ("remaining", "spendable"):
                        d["telemetry"]["budget"][k][action.removeprefix("debit_")] -= 1
                if action.endswith("_epoch"):
                    b = d["telemetry"]["budget"]
                    b["spendable"][action] = b["remaining"][action]
                    b["successor"][action] = 0
                if action == "late":
                    d["us"] += 13_000_000
                if action == "wal":
                    d["suffix"][0][2].pop()
                if action == "debit":
                    d["telemetry"]["data"]["wal_rows"] = 1
                if action == "key":
                    d["keys"].pop()
                if action == "stale":
                    d["results"]["sales"]["rows"][0][2] = "0"
                if action == "exposure":
                    d["stats"]["failed"][0] += 1
                if action == "mapping":
                    d["lineage"]["mapping"] += 1
                if action == "image":
                    d["lineage"]["images"].pop()
                if action == "restore":
                    d["restore_us"] = 12_000_001
                if action.removesuffix("_retry") in ("binding", "member", "last", "rows"):
                    del d["frames"][1][action.removesuffix("_retry")]
                if action == "work":
                    d["kernel"][0] = 1_500_000_001
                if action == "missing_head":
                    d["survivors"] = [v for v in d["survivors"] if bytes(v[1]) != HEAD]
                if action == "balance":
                    r["left"] += 1
                if action == "debt":
                    d["eligible"] = ["unretired"]
                if action in ("missing_telemetry", "missing_stats"):
                    del d[action.removeprefix("missing_")]
                if action.startswith("reserve_"):
                    domain = action.removeprefix("reserve_")
                    b = d["telemetry"]["budget"]
                    b["spendable"][domain] = b["remaining"][domain] - 2*FRESH[domain] + 1
                if action.startswith("projection_"):
                    domain = action.removeprefix("projection_")
                    d["telemetry"]["budget"]["spendable"][domain] = 7 if domain == "wal" else 134
                if action.endswith("_revision"):
                    change, field = action.split("_", 1)
                    if change == "missing":
                        del d["refs"]["highwaters"][field]
                    else:
                        d["refs"]["highwaters"][field] += 1
                if action in ("duplicate", "reorder", "duplicate_retry"):
                    i += 1
                    yield dict(next(source) if action == "reorder" else r, i=i)
            if action == "late" and changed:
                r["us"] += 13_000_000
            i += 1
            yield dict(r, i=i)

    for action, event in cases:
        try:
            Replay(corrupt(action, event), *fixture).run()
        except ValueError:
            continue
        raise ValueError(f"undetected {action} {event}")
    with path.open("rb") as stream:
        lines = iter(lambda: stream.readline(MIB + 1), b"")
        try:
            for _ in parse_log(line for line in lines if not line.startswith(b"test ")):
                pass
        except ValueError as error:
            require(str(error) == "incomplete test summary", "unexpected summary control failure")
        else:
            raise ValueError("undetected missing test summaries")
    return [f"{action}_{event}" for action, event in cases] + ["missing_summaries"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("rows", type=int, choices=(32, 256, 1024))
    parser.add_argument("arm", choices=("ordinary", "lifecycle"))
    parser.add_argument("service", choices=("preflight", "uninterrupted", "resume-limit", "supervised",
                                            "replay1", "replay3", "replay-check", "replay-check3"))
    parser.add_argument("--sha256", help="require this exact raw log digest")
    parser.add_argument("--mutations", action="store_true")
    args = parser.parse_args()
    fixture = args.rows, args.arm, args.service
    digest = hashlib.sha256()
    replay = Replay(events(args.log, digest), *fixture)
    try:
        result = replay.run()
    except (ValueError, KeyError, IndexError, TypeError) as error:
        # Preserve the stopping point for diagnosis. Partial runs never emit
        # an accepted result, even when some crossings were already present.
        raise ValueError(f"{error} near event {replay.i}, cut {replay.cut}, "
                         f"window {replay.window}, crossings {len(replay.crossings)}, "
                         f"complete events {replay.counts['complete']}") from error
    result["sha256"] = digest.hexdigest()
    require(args.sha256 is None or args.sha256 == result["sha256"], "raw digest mismatch")
    if args.mutations:
        result["rejected_mutations"] = mutations(args.log, fixture, result["counts"],
                                                 replay.first_due_poll)
    print(json.dumps({"n": args.rows, "arm": args.arm, "mode": args.service, **result}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, IndexError, TypeError) as error:
        raise SystemExit(f"invalid MS-148 component receipt: {error}") from error

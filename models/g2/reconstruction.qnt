// MS-146 / MS-147 reconstruction model. Zero denotes absence. A and B are one
// projection group, C is another. MS-147 adds the compact sequence-1 SeedReceipt
// (profile count, canonical bytes, digest), sequence-1-only digest lifetime,
// compacted head final-keyspace validation, and format isolation.
module reconstruction {
  type Rows = { a: int, b: int, c: int }
  var s: { phase: str, owner: int, writer: int, cut: int, effects: int,
    confirmed: int, feedback: int, warm: Rows, remote: Rows, staged: Rows,
    lastWriter: int, handoff: int,
    format: int, compacted: bool,
    seedPresent: bool, seedCount: int, seedBytes: int, seedDigest: int }

  pure val empty = { a: 0, b: 0, c: 0 }
  pure val ms147Format = 147
  // Independent full images for the five transactions, indexed by cut.
  pure def reference(n) =
    if (n == 0) empty
    else if (n == 1) { a: 1, b: 2, c: 0 }
    else if (n == 2) { a: 1, b: 2, c: 3 }
    else if (n == 3) { a: 2, b: 0, c: 3 }
    else if (n == 4) { a: 0, b: 0, c: 1 }
    else { a: 1, b: 3, c: 1 }

  pure def rowCount(r: Rows): int =
    (if (r.a != 0) 1 else 0) + (if (r.b != 0) 1 else 0) + (if (r.c != 0) 1 else 0)

  pure def rowBytes(r: Rows): int =
    (if (r.a != 0) 56 else 0) + (if (r.b != 0) 56 else 0) + (if (r.c != 0) 56 else 0)

  // Abstract canonical ordered digest over (domain, count, bytes, a, b, c).
  pure def rowDigest(r: Rows): int =
    147 * 100000 + rowCount(r) * 10000 + rowBytes(r) * 100 + r.a * 16 + r.b * 4 + r.c

  action init = s' = { phase: "ready", owner: 1, writer: 0, cut: 0,
    effects: 0, confirmed: 0, feedback: 0, warm: empty, remote: empty,
    staged: empty, lastWriter: 0, handoff: 0,
    format: ms147Format, compacted: false,
    seedPresent: false, seedCount: 0, seedBytes: 0, seedDigest: 0 }

  val ready = s.phase == "ready"
  val pending = s.phase == "pending"
  val down = s.phase == "down"
  val candidate = if (s.cut == 0) { ...s.warm, a: 1, b: 2 }
    else if (s.cut == 1) { ...s.warm, c: 3 }
    else if (s.cut == 2) { ...s.warm, a: s.warm.a + 1, b: 0 }
    else if (s.cut == 3) { ...s.warm, a: 0, c: 1 }
    else { ...s.warm, a: 1, b: 3 }
  action prepare = all { ready, s.cut < 5,
    s' = { ...s, phase: "pending", staged: candidate, writer: s.owner } }

  // Apply only dirty keys to the durable image, including deletions.
  val merged = {
    a: if (s.staged.a != s.warm.a) s.staged.a else s.remote.a,
    b: if (s.staged.b != s.warm.b) s.staged.b else s.remote.b,
    c: if (s.staged.c != s.warm.c) s.staged.c else s.remote.c }
  val nextCut = s.cut + 1
  // Compact SeedReceipt exists strictly at sequence 1; cleared at sequence >= 2.
  val batch = { ...s, phase: "durable", remote: merged, cut: nextCut,
    effects: s.effects + 1, lastWriter: s.writer, writer: 0,
    seedPresent: nextCut == 1,
    seedCount: if (nextCut == 1) rowCount(merged) else 0,
    seedBytes: if (nextCut == 1) rowBytes(merged) else 0,
    seedDigest: if (nextCut == 1) rowDigest(merged) else 0 }
  action commit = all { pending, s.writer == s.owner, s' = batch }
  action confirm = all { s.phase == "durable",
    s' = { ...s, phase: "ready", warm: s.staged, confirmed: s.cut } }
  action ack = all { ready, s.feedback < s.confirmed,
    s' = { ...s, feedback: s.confirmed } }
  // Head compaction drops superseded WAL payloads; Layer 3 validates final keyspace.
  action compact = all { ready, s.cut >= 1, not(s.compacted),
    s' = { ...s, compacted: true } }
  // A stop before commit resolves absent. After commit a lost response
  // resolves present. Native drain and exclusion precede the second owner.
  action crash = all { not(down), s.owner == 1,
    s' = { ...s, phase: "down", warm: empty, staged: empty, confirmed: 0 } }
  action recover = all { down,
    s' = { ...s, phase: "ready", owner: 2, handoff: s.cut, warm: s.remote, confirmed: s.cut } }
  action stale = all { ready, s.writer == 1, s.owner == 2,
    s' = { ...s, writer: 0 } }
  action retry = all { ready, s.cut > 0, s' = s }
  action step = any { prepare, commit, confirm, ack, compact, crash, recover, stale, retry }

  val complete = s.remote == reference(s.cut)
  val visible = not(ready) or (s.warm == reference(s.cut) and s.confirmed == s.cut)
  val once = s.effects == s.cut
  // A stopped process has discarded volatile confirmation. At all live
  // boundaries, feedback must stay behind confirmed durable progress.
  val durable = s.feedback <= s.cut and s.confirmed <= s.cut
    and (down or s.feedback <= s.confirmed)
  // With one handoff, check every post-handoff commit against its owner.
  val fenced = s.cut <= s.handoff or s.lastWriter == s.owner
  // Sequence-1-only SeedReceipt lifetime and exact canonical proof.
  val seedLifetime = (s.cut == 1) == s.seedPresent
    and (if (s.seedPresent)
      s.seedCount == rowCount(s.remote)
        and s.seedBytes == rowBytes(s.remote)
        and s.seedDigest == rowDigest(s.remote)
        and ((s.seedCount == 0) == (s.seedBytes == 0))
    else
      s.seedCount == 0 and s.seedBytes == 0 and s.seedDigest == 0)
  val formatIsolated = s.format == ms147Format
  val safe = complete and visible and once and durable and fenced and seedLifetime and formatIsolated

  run write = prepare.then(commit).then(confirm)
  run fullTest = init.then(write).then(write).then(write).then(write).then(write)
    .then(ack).then(crash).then(recover).expect(safe and s.cut == 5)
  run lostTest = init.then(write).then(write).then(prepare).then(commit)
    .then(crash).then(recover).then(retry).then(ack).expect(safe and s.feedback == 3)
  run absentTest = init.then(write).then(prepare).then(crash).then(recover)
    .then(stale).then(write).expect(safe and s.cut == 2)

  // MS-147 positive schedules: compact seed -> first update, lost seed response, compacted head reopen.
  run seedAndFirstUpdateTest = init.then(write)
    .expect(safe and s.cut == 1 and s.seedPresent and s.seedCount == 2 and s.seedBytes == 112)
    .then(write)
    .expect(safe and s.cut == 2 and not(s.seedPresent) and s.seedDigest == 0)
    .then(crash).then(recover).then(write)
    .expect(safe and s.cut == 3 and not(s.seedPresent))
  run seedLostBeforeTest = init.then(prepare).then(crash).then(recover)
    .expect(safe and s.cut == 0 and not(s.seedPresent))
    .then(write)
    .expect(safe and s.cut == 1 and s.seedPresent)
  run seedLostAfterTest = init.then(prepare).then(commit).then(crash).then(recover)
    .expect(safe and s.cut == 1 and s.seedPresent and s.seedDigest == rowDigest(reference(1)))
    .then(retry).then(ack).then(write)
    .expect(safe and s.cut == 2 and not(s.seedPresent))
  run compactedHeadTest = init.then(write).then(write).then(compact)
    .then(crash).then(recover).then(write)
    .expect(safe and s.compacted and s.cut == 3 and not(s.seedPresent))

  // Existing MS-146 negative controls.
  run omitTest = init.then(prepare)
    .then(s' = { ...batch, remote: { ...merged, b: s.remote.b } }).expect(not(complete))
  run deleteTest = init.then(write).then(write).then(prepare)
    .then(s' = { ...batch, remote: { ...merged, b: s.remote.b } }).expect(not(complete))
  run overwriteTest = init.then(write).then(prepare)
    .then(s' = { ...batch, remote: { ...empty, c: s.staged.c } }).expect(not(complete))
  run earlyTest = init.then(prepare).then(s' = { ...s, feedback: 1 }).expect(not(durable))
  run earlyConfirmTest = init.then(prepare).then(commit)
    .then(s' = { ...s, feedback: s.cut }).expect(not(safe))
  run doubleTest = init.then(prepare).then(commit).then(crash).then(recover)
    .then(s' = { ...s, effects: s.effects + 1 }).expect(not(once))
  run fenceTest = init.then(prepare).then(crash).then(recover)
    .then(s' = { ...batch, remote: reference(1) }).expect(complete and not(fenced))
  run localTest = init.then(write).then(crash)
    .then(s' = { ...s, phase: "ready", owner: 2, confirmed: s.cut, warm: s.staged })
    .expect(not(visible))

  // MS-147 negative controls: missing/extra/swapped seed keys, digest/count/bytes mismatch,
  // seq-1 seed retained past seq 1, and cross-format mismatch.
  run seedMissingKeyTest = init.then(prepare)
    .then(s' = { ...batch, remote: { a: 1, b: 0, c: 0 } }).expect(not(safe) and not(seedLifetime))
  run seedExtraKeyTest = init.then(prepare)
    .then(s' = { ...batch, remote: { a: 1, b: 2, c: 9 } }).expect(not(safe) and not(seedLifetime))
  run seedSwappedKeyTest = init.then(prepare)
    .then(s' = { ...batch, remote: { a: 2, b: 1, c: 0 } }).expect(not(safe) and not(seedLifetime))
  run seedDigestMismatchTest = init.then(prepare)
    .then(s' = { ...batch, seedDigest: batch.seedDigest + 1 }).expect(not(safe) and not(seedLifetime))
  run seedCountMismatchTest = init.then(prepare)
    .then(s' = { ...batch, seedCount: batch.seedCount + 1 }).expect(not(safe) and not(seedLifetime))
  run seedBytesMismatchTest = init.then(prepare)
    .then(s' = { ...batch, seedBytes: batch.seedBytes + 1 }).expect(not(safe) and not(seedLifetime))
  run seedRetainedSeq2Test = init.then(write).then(prepare)
    .then(s' = { ...batch, seedPresent: true, seedCount: 3, seedBytes: 168, seedDigest: rowDigest(merged) })
    .expect(not(safe) and not(seedLifetime))
  run wrongFormatTest = init.then(write)
    .then(s' = { ...s, format: 146 }).expect(not(safe) and not(formatIsolated))
}

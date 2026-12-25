// Proposed MS-146 discriminator. Zero denotes absence. A and B are one
// projection group, C is another. Both succeed in this bounded workload.
module reconstruction {
  type Rows = { a: int, b: int, c: int }
  var s: { phase: str, owner: int, writer: int, cut: int, effects: int,
    confirmed: int, feedback: int, warm: Rows, remote: Rows, staged: Rows,
    lastWriter: int, handoff: int }

  pure val empty = { a: 0, b: 0, c: 0 }
  // Independent full images for the five transactions, indexed by cut.
  pure def reference(n) =
    if (n == 0) empty
    else if (n == 1) { a: 1, b: 2, c: 0 }
    else if (n == 2) { a: 1, b: 2, c: 3 }
    else if (n == 3) { a: 2, b: 0, c: 3 }
    else if (n == 4) { a: 0, b: 0, c: 1 }
    else { a: 1, b: 3, c: 1 }

  action init = s' = { phase: "ready", owner: 1, writer: 0, cut: 0,
    effects: 0, confirmed: 0, feedback: 0, warm: empty, remote: empty,
    staged: empty, lastWriter: 0, handoff: 0 }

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
  val batch = { ...s, phase: "durable", remote: merged, cut: s.cut + 1,
    effects: s.effects + 1, lastWriter: s.writer, writer: 0 }
  action commit = all { pending, s.writer == s.owner, s' = batch }
  action confirm = all { s.phase == "durable",
    s' = { ...s, phase: "ready", warm: s.staged, confirmed: s.cut } }
  action ack = all { ready, s.feedback < s.confirmed,
    s' = { ...s, feedback: s.confirmed } }
  // A stop before commit resolves absent. After commit a lost response
  // resolves present. Native drain and exclusion precede the second owner.
  action crash = all { not(down), s.owner == 1,
    s' = { ...s, phase: "down", warm: empty, staged: empty, confirmed: 0 } }
  action recover = all { down,
    s' = { ...s, phase: "ready", owner: 2, handoff: s.cut, warm: s.remote, confirmed: s.cut } }
  action stale = all { ready, s.writer == 1, s.owner == 2,
    s' = { ...s, writer: 0 } }
  action retry = all { ready, s.cut > 0, s' = s }
  action step = any { prepare, commit, confirm, ack, crash, recover, stale, retry }

  val complete = s.remote == reference(s.cut)
  val visible = not(ready) or (s.warm == reference(s.cut) and s.confirmed == s.cut)
  val once = s.effects == s.cut
  // A stopped process has discarded volatile confirmation. At all live
  // boundaries, feedback must stay behind confirmed durable progress.
  val durable = s.feedback <= s.cut and s.confirmed <= s.cut
    and (down or s.feedback <= s.confirmed)
  // With one handoff, check every post-handoff commit against its owner.
  val fenced = s.cut <= s.handoff or s.lastWriter == s.owner
  val safe = complete and visible and once and durable and fenced

  run write = prepare.then(commit).then(confirm)
  run fullTest = init.then(write).then(write).then(write).then(write).then(write)
    .then(ack).then(crash).then(recover).expect(safe and s.cut == 5)
  run lostTest = init.then(write).then(write).then(prepare).then(commit)
    .then(crash).then(recover).then(retry).then(ack).expect(safe and s.feedback == 3)
  run absentTest = init.then(write).then(prepare).then(crash).then(recover)
    .then(stale).then(write).expect(safe and s.cut == 2)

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
}

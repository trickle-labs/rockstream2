// MS-110 proposal. One lost domain, at most two private attempts, one selection.
// Distinct cuts deliberately reuse numeric positions across incarnations.
module replacement {
  type Cut = {inc: int, pos: int}
  type Request = {op: int, store: int, epoch: int, parent: Cut, slot: int}
  type Receipt = {cut: Cut, body: int}
  pure val none = {inc: 0, pos: 0}
  pure val a = {inc: 1, pos: 3}
  pure val frozen = {cut: {inc: 1, pos: 1}, rows: 7, failed: {inc: 1, pos: 2}, error: "overflow"}
  pure val blank = {op: 0, store: 0, epoch: 0, parent: none, slot: 0}
  pure def grant(n) = {op: n, store: 9, epoch: 10 + n, parent: a, slot: 20 + n}
  var s: {phase: str, attempt: int, pending: bool, binding: Request,
    gap: {prior: Cut, seed: Cut}, head: Cut, seq: int, floor: Cut, receipt: Receipt,
    image: int, healthy: {cut: Cut, rows: int}, frozen: {cut: Cut, rows: int, failed: Cut, error: str},
    effects: int, confirmed: Cut, feedback: Cut, input: Receipt, reply: str}
  val request = grant(s.attempt)
  val seed = {inc: request.slot, pos: 3}
  val c = {cut: {inc: request.slot, pos: 4}, body: 44}
  val ready = s.phase == "ready"
  action init = s' = {phase: "lost", attempt: 1, pending: false, binding: blank,
    gap: {prior: none, seed: none}, head: a, seq: 3, floor: a, receipt: {cut: a, body: 33},
    image: 1, healthy: {cut: a, rows: 10}, frozen: frozen,
    effects: 0, confirmed: a, feedback: none, input: {cut: none, body: 0}, reply: ""}

  // A fresh grant represents an explicit operator request under verified exclusion.
  action refuse = s' = { ...s, phase: "blocked" }
  action build(r) = all { s.phase == "lost", s.attempt <= 2,
    if (r == request and r.parent == s.head) s' = { ...s, phase: "building" } else refuse }
  action discard = s' = { ...s, phase: "lost", attempt: s.attempt + 1 }
  action loseSlot = all { s.phase == "building", discard }
  action submit(r, certified) = all { s.phase == "building",
    if (certified and r == request and r.parent == s.head) s' = { ...s, phase: "uncertain", pending: true }
    else refuse }
  // A crash closes service, but the already dispatched create may still win.
  action interrupt = all { s.phase == "uncertain", s' = { ...s, phase: "stopped" } }
  action commitCandidate = all { s.pending,
    s' = { ...s, pending: false, binding: request, gap: {prior: s.head, seed: seed},
      head: seed, seq: 1, floor: seed, receipt: {cut: seed, body: request.op},
      image: 2, healthy: {cut: seed, rows: 20} } }
  action absent = all { s.pending, s' = { ...s, pending: false } }
  action recover(r) = all { s.phase == "uncertain" or s.phase == "stopped", not(s.pending),
    if (r != request) refuse
    else if (s.binding == r and s.head == seed)
      s' = { ...s, phase: "ready", confirmed: s.head }
    else if (s.binding == blank and s.head == r.parent) discard
    else refuse }
  action loseSelectedSlot = all { ready, refuse }
  action ack = all { ready, s' = { ...s, feedback: s.confirmed } }

  // One complete post-S input. Its old image becomes invalid on replay.
  action reject(tx, why) = s' = { ...s, phase: "blocked", input: tx, reply: why }
  action acceptInput(tx, bypassLineage) = all { ready,
    if (not(bypassLineage) and tx.cut.inc != s.head.inc) reject(tx, "foreign")
    else if (tx.cut.pos < s.floor.pos) reject(tx, "expired")
    else if (tx.cut.pos == s.head.pos and s.seq == 1) reject(tx, "seed")
    else if (tx.cut.pos == s.head.pos)
      (if (tx.body == s.receipt.body) s' = { ...s, input: tx, reply: "replay" }
       else reject(tx, "conflict"))
    else if (tx.cut.pos == c.cut.pos and tx.body == c.body and s.image == 2)
      s' = { ...s, head: tx.cut, seq: s.seq + 1, floor: tx.cut, receipt: tx, image: 3,
        healthy: {cut: tx.cut, rows: 30}, effects: s.effects + 1, confirmed: tx.cut,
        input: tx, reply: "applied" }
    else reject(tx, "invalid") }
  val stale = { ...s.receipt, cut: { ...s.head, inc: 1 } }
  val conflict = { ...s.receipt, body: 99 }
  val wrong = { ...request, op: 99 }
  action step = any { build(request), loseSlot, submit(request, true), interrupt, commitCandidate,
    absent, recover(request), recover(wrong), ack, acceptInput(c, false),
    acceptInput(stale, false), acceptInput(conflict, false), loseSelectedSlot,
    all { s.phase == "blocked" or s.attempt > 2, s' = s } }

  val safe = and {
    s.floor == s.head and s.receipt.cut == s.head and s.healthy.cut == s.head,
    s.frozen == frozen,
    (s.binding == blank and s.head == a and s.seq == 3 and s.receipt.body == 33 and
      s.image == 1 and s.healthy.rows == 10 and s.effects == 0 and s.gap == {prior: none, seed: none}) or
    (s.binding == request and s.gap == {prior: a, seed: seed} and
      ((s.head == seed and s.seq == 1 and s.receipt.body == request.op and
        s.image == 2 and s.healthy.rows == 20 and s.effects == 0) or
       (s.receipt == c and s.seq == 2 and s.image == 3 and s.healthy.rows == 30 and s.effects == 1))),
    not(s.phase == "uncertain" or s.phase == "stopped") or
      (s.confirmed == a and s.feedback == none),
    not(ready) or (not(s.pending) and s.binding == request and s.confirmed == s.head),
    s.feedback == none or (s.feedback.inc == s.confirmed.inc and
      s.feedback.pos <= s.confirmed.pos and s.confirmed == s.head),
    not(s.reply == "replay" or s.reply == "applied") or s.input == s.receipt
  }

  action start = init.then(build(request)).then(submit(request, true))
  action selected = start.then(commitCandidate)
  action resume = selected.then(recover(request))
  action update = acceptInput(c, false)
  run committedTest = resume.expect(safe and s.feedback == none)
    .then(ack).then(update).then(ack).expect(safe and s.feedback == c.cut and s.effects == 1)
  run retryTest = start.then(interrupt).then(absent).then(recover(request))
    .then(build(request)).then(submit(request, true)).then(commitCandidate).then(recover(request))
    .expect(safe and ready and s.binding == grant(2))
  run absentTest = start.then(absent).then(recover(request)).expect(safe and s.head == a)
  run lateTest = start.then(interrupt).then(commitCandidate).then(recover(request))
    .expect(safe and ready and s.head == seed)
  run lostReplyTest = selected.then(interrupt).then(recover(request))
    .expect(safe and ready and s.seq == 1 and s.feedback == none)
  run selectedSlotLossTest = resume.then(loseSelectedSlot).expect(safe and s.phase == "blocked" and s.head == seed)
  run lostSlotTest = init.then(build(request)).then(loseSlot).expect(safe and s.head == a)
    .then(build(grant(1))).expect(s.phase == "blocked")
  run failedCandidateTest = init.then(build(request)).then(submit(request, false))
    .expect(safe and s.phase == "blocked" and s.head == a and not(s.pending))
  run staleEpochTest = init.then(build(request)).then(submit({ ...request, epoch: 10 }, true))
    .expect(safe and s.phase == "blocked" and not(s.pending))
  run foreignStoreTest = init.then(build({ ...request, store: 8 })).expect(safe and s.phase == "blocked")
  run staleParentTest = init.then(build({ ...request, parent: { ...a, inc: 8 } }))
    .expect(safe and s.phase == "blocked")
  run foreignOperationTest = selected.then(recover(wrong))
    .expect(safe and s.phase == "blocked" and s.head == seed)
  run conflictingOperationTest = selected.then(recover({ ...request, slot: 99 }))
    .expect(safe and s.phase == "blocked" and s.head == seed)
  run reseedTest = resume.then(acceptInput(s.receipt, false))
    .expect(safe and s.reply == "seed" and s.head == seed)
  run replayTest = resume.then(update).then(update).expect(safe and s.reply == "replay" and s.effects == 1)
  run expiredTest = resume.then(update).then(acceptInput({cut: seed, body: request.op}, false))
    .expect(safe and s.reply == "expired" and s.head == c.cut)
  run conflictTest = resume.then(update).then(acceptInput(conflict, false))
    .expect(safe and s.reply == "conflict" and s.head == c.cut)
  run oldIncarnationTest = resume.then(update).then(acceptInput(stale, false))
    .expect(safe and s.reply == "foreign" and s.head == c.cut)
  run foreignInputTest = resume.then(acceptInput({ ...c, cut: { ...c.cut, inc: 8 } }, false))
    .expect(safe and s.reply == "foreign" and s.head == seed)

  run bypassLineageTest = resume.then(update).then(acceptInput(stale, true)).expect(not(safe))
  run wrongPayloadTest = selected.then(s' = { ...s, binding: { ...request, slot: 99 } }).expect(not(safe))
  run wrongParentTest = selected.then(s' = { ...s, binding: { ...request, parent: none } }).expect(not(safe))
  run wrongOperationTest = selected.then(s' = { ...s, binding: wrong }).expect(not(safe))
  run missingGapTest = resume.then(update).then(s' = { ...s, gap: {prior: none, seed: none} }).expect(not(safe))
  run tornTest = start.then(s' = { ...s, image: 2 }).expect(not(safe))
  run thawTest = selected.then(s' = { ...s, frozen: { ...frozen, error: "" } }).expect(not(safe))
  run wrongFrozenTest = resume.then(update)
    .then(s' = { ...s, frozen: { ...frozen, cut: seed } }).expect(not(safe))
  run wrongHealthyTest = selected.then(s' = { ...s, healthy: { ...s.healthy, cut: a } }).expect(not(safe))
  run earlyFeedbackTest = selected.then(s' = { ...s, feedback: seed }).expect(not(safe))
  run earlyReadTest = start.then(interrupt).then(s' = { ...s, phase: "ready" }).expect(not(safe))
  run duplicateTest = resume.then(update).then(s' = { ...s, effects: 2 }).expect(not(safe))
  run omittedTest = resume.then(update).then(s' = { ...s, effects: 0 }).expect(not(safe))
}

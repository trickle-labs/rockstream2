// P2.2 / M2. One active group, successive cuts, fixed plan and schema.
// A (cut, generation) pair identifies a key for the fixed content. Zero means absent.
// Keep the root version observed by a prepared writer across an intervening CAS.
module pending {
  // The revision selecting a publication is its unique ID. Zero is no parent.
  var upper: int
  var input: int
  var headId: int
  var parent: int
  var target: int
  var priorHead: int
  var priorUpper: int
  var lastParent: int
  var committedKey: int
  var rev: int
  var owner: int
  var pendingKey: int
  var staged: int // 0 absent, 1 matching durable bytes, 2 conflicting bytes
  var publisher: int
  var publishedKey: int
  var base: int
  var writer: int
  var poisoned: bool
  // History variables independent of the selected descriptor.
  var reserved: int
  var atCommit: int
  var effects: int
  var event: str
  var reply: str

  val s = { upper: upper, input: input, headId: headId,
    parent: parent, target: target, priorHead: priorHead,
    priorUpper: priorUpper, lastParent: lastParent, committedKey: committedKey,
    rev: rev, owner: owner, pendingKey: pendingKey, staged: staged,
    publisher: publisher, publishedKey: publishedKey, base: base, writer: writer,
    poisoned: poisoned, reserved: reserved, atCommit: atCommit, effects: effects }

  action move(n, op, result) = all {
    upper' = n.upper, input' = n.input, headId' = n.headId,
    parent' = n.parent, target' = n.target, priorHead' = n.priorHead,
    priorUpper' = n.priorUpper, lastParent' = n.lastParent, committedKey' = n.committedKey,
    rev' = n.rev, owner' = n.owner, pendingKey' = n.pendingKey, staged' = n.staged,
    publisher' = n.publisher, publishedKey' = n.publishedKey,
    base' = n.base, writer' = n.writer, poisoned' = n.poisoned,
    reserved' = n.reserved, atCommit' = n.atCommit, effects' = n.effects,
    event' = op, reply' = result
  }
  action init = move({ upper: -1, input: 0, headId: 0,
    parent: 0, target: 0, priorHead: 0,
    priorUpper: -1, lastParent: 0, committedKey: 0,
    rev: 0, owner: 1, pendingKey: 0, staged: 0,
    publisher: 0, publishedKey: 0, base: 0, writer: 0, poisoned: false,
    reserved: 0, atCommit: 0, effects: 0 }, "open", "ok")

  // Lost PUT + successful reread resolves to the selected key. A lost
  // reconciliation read leaves the root committed but the handle unusable.
  val available = not(poisoned) and reply != "lost"
  // At most one accepted transaction ahead. The first input also registers
  // the client. These two successful writes are grouped only for this model.
  action accept = all {
    available, pendingKey == 0, input == upper,
    move({ ...s, input: input + 1, rev: rev + (if (input == 0) 2 else 1) }, "accept", "ok")
  }
  action reserve(lost) = all {
    available, upper < input, pendingKey == 0,
    move({ ...s, rev: rev + 1, pendingKey: owner, reserved: owner,
      staged: 0, parent: headId, target: upper + 1,
      base: rev + 1, writer: owner },
      if (lost) "loseReserve" else "reserve", if (lost) "lost" else "ok")
  }
  action reopen = move({ ...s, rev: rev + 1, owner: owner + 1, poisoned: false,
      writer: if (available) writer else 0 },
    "reopen", "ok")
  // Content class 1 is the reserved delta, 2 a different digest.
  action recover(content) = all {
    available, pendingKey != 0,
    if (content == 1)
      move({ ...s, base: rev, writer: owner }, "reuse", "ok")
    else
      move(s, "mismatch", "conflict")
  }
  action reuse = recover(1)
  action mismatch = recover(2)
  action stage(bad) = all {
    available, pendingKey != 0, writer == owner, staged == 0,
    move({ ...s, staged: if (bad) 2 else 1 }, if (bad) "corrupt" else "stage", "ok")
  }

  // This is the only visibility transition. The old handle may have verified
  // its bytes before a takeover. Only the conditional root write fences it.
  def selected(key, expected) = { ...s, rev: rev + 1, pendingKey: 0,
    priorHead: headId, priorUpper: upper, lastParent: expected,
    headId: rev + 1, upper: target, committedKey: reserved,
    publisher: writer, publishedKey: key, atCommit: owner,
    effects: effects + 1 }
  action publish(expected, key, lost, skipCas, skipBytes) = all {
    available, pendingKey != 0, writer != 0,
    if (expected != headId or expected != parent or target != upper + 1 or target > input)
      move(s, "wrongParent", "conflict")
    else if (key != pendingKey)
      move(s, "wrongKey", "conflict")
    else if (staged != 1 and not(skipBytes))
      move(s, "publish", "corrupt")
    else if (base != rev and not(skipCas))
      move(s, "publish", "fenced")
    else
      move(selected(key, expected), if (lost) "losePublish" else "publish", if (lost) "lost" else "ok")
  }
  // Reread by content for reservation, by the exact committed identity
  // for publication. An unreadable root must never acknowledge success.
  action reconcile(readable) = all {
    reply == "lost",
    if (readable)
      move(s, "resolve", if (event == "loseReserve")
        (if (pendingKey == writer) "ok" else "conflict")
        else (if (publisher == writer and publishedKey == reserved) "ok" else "conflict"))
    else
      move({ ...s, poisoned: true }, "unreadable", "unknown")
  }
  action retry = all {
    available, publisher != 0, move(s, "retry", "ok")
  }
  action wrongKey = all {
    writer == owner, pendingKey != owner, publish(parent, owner, false, false, false)
  }
  action wrongParent = all {
    headId > 0, writer == owner, publish(0, pendingKey, false, false, false)
  }
  action retryFirst = all {
    available, upper > 0, move(s, "retryFirst", "ok")
  }
  action blocked = all { poisoned, move(s, "blocked", "unknown") }
  action submit = publish(parent, pendingKey, false, false, false)
  action lose = publish(parent, pendingKey, true, false, false)

  action step = any {
    accept, wrongParent, retryFirst, reserve(false), reserve(true), reopen, reuse, mismatch, stage(false), stage(true),
    submit, lose, reconcile(true), reconcile(false), retry, wrongKey, blocked
  }

  val safety = and {
    // INV-02/03: continuous protection and atomic handoff.
    reserved == 0 or pendingKey == reserved or (pendingKey == 0 and publishedKey == reserved),
    publisher == 0 or (publishedKey == committedKey and publishedKey != 0),
    upper <= input,
    headId == 0 or (lastParent == priorHead and priorHead < headId and upper == priorUpper + 1),
    event != "wrongParent" or reply == "conflict",
    staged == 0 or reserved != 0,
    headId == 0 or pendingKey != 0 or staged == 1,
    event != "losePublish" or (pendingKey == 0 and headId == rev),
    event != "publish" or reply != "ok" or (pendingKey == 0 and headId == rev),
    event != "retryFirst" or (upper > 0 and reply == "ok"),
    // INV-04: compare against authority at selection, not at retry.
    publisher == 0 or publisher == atCommit,
    // INV-05: one effect and no success for an unresolved publication.
    effects == upper + 1,
    not(Set("publish", "retry").contains(event))
      or reply != "ok" or (publisher != 0 and effects > 0),
    event != "resolve" or (reply == "ok" and
      ((pendingKey == writer and pendingKey != 0) or (publisher == writer and publisher != 0))),
    event != "wrongKey" or reply == "conflict",
    event != "mismatch" or reply == "conflict",
    event != "unreadable" or (poisoned and reply == "unknown"),
    not(poisoned) or reply == "unknown"
  }

  val inductive = and {
    upper.in(Int), input.in(Int), headId.in(Int),
    parent.in(Int), target.in(Int), priorHead.in(Int),
    priorUpper.in(Int), lastParent.in(Int), committedKey.in(Int),
    rev.in(Int), owner.in(Int), pendingKey.in(Int), staged.in(0.to(2)),
    publisher.in(Int), publishedKey.in(Int), base.in(Int), writer.in(Int),
    poisoned.in(Set(false, true)), reserved.in(Int), atCommit.in(Int), effects.in(Int),
    event.in(Set("accept", "wrongParent", "retryFirst", "open", "reserve", "loseReserve", "wrongKey", "reopen", "reuse",
      "mismatch", "stage", "corrupt", "publish", "losePublish", "resolve", "unreadable", "retry", "blocked")),
    reply.in(Set("ok", "lost", "unknown", "conflict", "corrupt", "fenced")),
    owner > 0, base <= rev, writer == 0 or base < rev or writer == owner,
    rev >= headId, headId >= 0, upper >= -1, input >= 0, input <= upper + 1,
    (headId == 0) == (upper == -1), (publisher == 0) == (headId == 0),
    headId != 0 or publishedKey == 0,
    (pendingKey == 0 or (parent == headId and target == upper + 1 and target <= input
      and pendingKey == reserved)),
    pendingKey != 0 or publishedKey == reserved,
    reply != "lost" or (not(poisoned) and writer != 0 and
      ((event == "loseReserve" and pendingKey == writer) or
       (event == "losePublish" and publisher == writer))),
    safety
  }

  // Seeded interleavings of takeover before/after stage and applied PUT loss.
  action prepareCut = any {
    reserve(false), reserve(true).then(reconcile(true))
  }
  action finishCut = any { submit, lose.then(reconcile(true)) }
  action stageCut = any {
    stage(false),
    reopen.then(reuse).then(stage(false)),
    stage(false).then(reopen).then(submit).then(reuse)
  }
  run generatedTest = init.then(prepareCut).then(stageCut).then(finishCut)
    .then(accept).then(prepareCut).then(stageCut).then(finishCut)
    .then(accept).then(prepareCut).then(stageCut).then(finishCut)
    .then(retryFirst).expect(upper == 2 and effects == 3 and safety)

  run chainTest = init.then(reserve(false)).then(stage(false)).then(submit)
    .then(accept).then(reserve(false)).then(stage(false)).then(reopen)
    .then(submit).then(reuse).then(wrongParent).then(lose).then(reconcile(true))
    .then(accept).then(reserve(true)).then(reconcile(true)).then(stage(false))
    .then(submit).then(reopen).then(retryFirst)
    .expect(upper == 2 and effects == 3 and safety)

  run takeoverTest = init.then(reserve(true)).then(reconcile(true))
    .then(submit).then(stage(false)).then(reopen).then(submit)
    .then(mismatch).then(reuse).then(wrongKey)
    .then(lose).then(reconcile(true)).then(reopen).then(retry)
    .expect(publisher == 2 and publishedKey == 1 and effects == 1)
  run reservationTest = init.then(reserve(true)).then(reconcile(false)).then(blocked)
    .then(reopen).then(reuse).then(stage(false)).then(submit)
    .expect(publisher == 2 and publishedKey == 1)
  run publicationTest = init.then(reserve(false)).then(stage(false))
    .then(lose).then(reconcile(false)).then(blocked).then(reopen).then(retry)
    .expect(publisher == 1 and effects == 1)
  run corruptionTest = init.then(reserve(false)).then(stage(true))
    .then(submit).expect(reply == "corrupt" and effects == 0)

  // Same transitions with a single guard/effect changed. Require a concrete violation.
  run forkTest = init.then(reserve(false)).then(stage(false)).then(submit)
    .then(accept).then(reserve(false)).then(stage(false))
    .then(move(selected(pendingKey, 0), "publish", "ok")).expect(not(safety))
  run skipTest = init.then(reserve(false)).then(stage(false))
    .then(move({ ...selected(pendingKey, parent), upper: 1 }, "publish", "ok")).expect(not(safety))
  run staleTest = init.then(reserve(false)).then(stage(false)).then(reopen)
    .then(publish(parent, pendingKey, false, true, false)).expect(not(safety))
  run missingTest = init.then(reserve(false))
    .then(publish(parent, pendingKey, false, false, true)).expect(not(safety))
  run replaceTest = init.then(reserve(false)).then(reopen)
    .then(move({ ...s, pendingKey: owner }, "reuse", "ok")).expect(not(safety))
  run wrongKeyTest = init.then(reserve(false)).then(stage(false)).then(reopen).then(reuse)
    .then(move(selected(owner, parent), "publish", "ok")).expect(not(safety))
  run duplicateTest = init.then(reserve(false)).then(stage(false)).then(submit)
    .then(move({ ...s, effects: effects + 1 }, "retry", "ok")).expect(not(safety))
  run falseAckTest = init.then(reserve(true))
    .then(move(s, "unreadable", "ok")).expect(not(safety))
  run noPoisonTest = init.then(reserve(true))
    .then(move(s, "unreadable", "unknown")).expect(not(safety))
}

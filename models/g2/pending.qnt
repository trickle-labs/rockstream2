// P2.2 / M2. One active group, first cut (no parent), fixed plan and schema.
// A generation identifies a key for the fixed content. Zero means absent.
// Keep the root version observed by a prepared writer across an intervening CAS.
module pending {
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

  val s = { rev: rev, owner: owner, pendingKey: pendingKey, staged: staged,
    publisher: publisher, publishedKey: publishedKey, base: base, writer: writer,
    poisoned: poisoned, reserved: reserved, atCommit: atCommit, effects: effects }

  action move(n, op, result) = all {
    rev' = n.rev, owner' = n.owner, pendingKey' = n.pendingKey, staged' = n.staged,
    publisher' = n.publisher, publishedKey' = n.publishedKey,
    base' = n.base, writer' = n.writer, poisoned' = n.poisoned,
    reserved' = n.reserved, atCommit' = n.atCommit, effects' = n.effects,
    event' = op, reply' = result
  }
  action init = move({ rev: 0, owner: 1, pendingKey: 0, staged: 0,
    publisher: 0, publishedKey: 0, base: 0, writer: 0, poisoned: false,
    reserved: 0, atCommit: 0, effects: 0 }, "open", "ok")

  // Lost PUT + successful reread resolves to the selected key. A lost
  // reconciliation read leaves the root committed but the handle unusable.
  val available = not(poisoned) and reply != "lost"
  action reserve(lost) = all {
    available, publisher == 0, pendingKey == 0,
    move({ ...s, rev: rev + 1, pendingKey: owner, reserved: owner,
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
  def selected(key) = { ...s, rev: rev + 1, pendingKey: 0,
    publisher: writer, publishedKey: key, atCommit: owner,
    effects: effects + 1 }
  action publish(key, lost, skipCas, skipBytes) = all {
    available, pendingKey != 0, writer != 0,
    if (key != pendingKey)
      move(s, "wrongKey", "conflict")
    else if (staged != 1 and not(skipBytes))
      move(s, "publish", "corrupt")
    else if (base != rev and not(skipCas))
      move(s, "publish", "fenced")
    else
      move(selected(key), if (lost) "losePublish" else "publish", if (lost) "lost" else "ok")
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
    writer == owner, pendingKey != owner, publish(owner, false, false, false)
  }
  action blocked = all { poisoned, move(s, "blocked", "unknown") }
  action submit = publish(pendingKey, false, false, false)
  action lose = publish(pendingKey, true, false, false)

  action step = any {
    reserve(false), reserve(true), reopen, reuse, mismatch, stage(false), stage(true),
    submit, lose, reconcile(true), reconcile(false), retry, wrongKey, blocked
  }

  val safety = and {
    // INV-02/03: continuous protection and atomic handoff.
    reserved == 0 or pendingKey == reserved or publishedKey == reserved,
    staged == 0 or reserved != 0,
    publisher == 0 or (staged == 1 and publishedKey != 0 and pendingKey == 0),
    // INV-04: compare against authority at selection, not at retry.
    publisher == 0 or publisher == atCommit,
    // INV-05: one effect and no success for an unresolved publication.
    effects <= 1,
    not(Set("publish", "retry").contains(event))
      or reply != "ok" or (publisher != 0 and effects == 1),
    event != "resolve" or (reply == "ok" and
      ((pendingKey == writer and pendingKey != 0) or (publisher == writer and publisher != 0))),
    event != "wrongKey" or reply == "conflict",
    event != "mismatch" or reply == "conflict",
    event != "unreadable" or (poisoned and reply == "unknown"),
    not(poisoned) or reply == "unknown"
  }

  val inductive = and {
    rev.in(Int), owner.in(Int), pendingKey.in(Int), staged.in(0.to(2)),
    publisher.in(Int), publishedKey.in(Int), base.in(Int), writer.in(Int),
    poisoned.in(Set(false, true)), reserved.in(Int), atCommit.in(Int), effects.in(Int),
    event.in(Set("open", "reserve", "loseReserve", "wrongKey", "reopen", "reuse",
      "mismatch", "stage", "corrupt", "publish", "losePublish", "resolve", "unreadable", "retry", "blocked")),
    reply.in(Set("ok", "lost", "unknown", "conflict", "corrupt", "fenced")),
    owner > 0, base <= rev, writer == 0 or base < rev or writer == owner,
    (if (publisher == 0)
       pendingKey == reserved and publishedKey == 0 and effects == 0
     else
       publishedKey == reserved and effects == 1),
    reply != "lost" or (not(poisoned) and writer != 0 and
      ((event == "loseReserve" and pendingKey == writer) or
       (event == "losePublish" and publisher == writer))),
    safety
  }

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
  run staleTest = init.then(reserve(false)).then(stage(false)).then(reopen)
    .then(publish(pendingKey, false, true, false)).expect(not(safety))
  run missingTest = init.then(reserve(false))
    .then(publish(pendingKey, false, false, true)).expect(not(safety))
  run replaceTest = init.then(reserve(false)).then(reopen)
    .then(move({ ...s, pendingKey: owner }, "reuse", "ok")).expect(not(safety))
  run wrongKeyTest = init.then(reserve(false)).then(stage(false)).then(reopen).then(reuse)
    .then(move(selected(owner), "publish", "ok")).expect(not(safety))
  run duplicateTest = init.then(reserve(false)).then(stage(false)).then(submit)
    .then(move({ ...s, effects: effects + 1 }, "retry", "ok")).expect(not(safety))
  run falseAckTest = init.then(reserve(true))
    .then(move(s, "unreadable", "ok")).expect(not(safety))
  run noPoisonTest = init.then(reserve(true))
    .then(move(s, "unreadable", "unknown")).expect(not(safety))
}

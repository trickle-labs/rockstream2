// MS-105. Fixed lineage, healthy seed at relative cut 0, one in-flight WAL
// create. Cut 2 fails the coupled projections and cut 3 reverses its input.
module native {
  var s: {phase: str, owner: int, writer: int, fence: bool, flushed: bool,
    head: int, receipt: int, effects: int, sales: int, orders: int, failed: int,
    confirmed: int, feedback: int, pin: int, oldest: int, staleSuccess: bool}

  action init = s' = {phase: "ready", owner: 1, writer: 0, fence: false, flushed: true,
    head: 0, receipt: 0, effects: 0, sales: 0, orders: 0, failed: 0,
    confirmed: 0, feedback: 0, pin: -1, oldest: 0, staleSuccess: false}

  val ready = s.phase == "ready"
  val stopped = s.phase == "stopped"
  action queue = all { ready, s' = { ...s, phase: "queued" } }
  action submit = all { s.phase == "queued",
    s' = { ...s, phase: "memory" } }
  action upload = all { s.phase == "memory",
    s' = { ...s, phase: "writing", writer: s.owner } }
  // A successful conditional create can arrive after process death. An
  // older writer can only hit the successor's slot if its fence is gone.
  val child = { ...s, phase: if (stopped) "stopped" else "durable", writer: 0,
    head: s.head + 1, receipt: s.head + 1, effects: s.effects + 1,
    sales: s.head + 1, orders: if (s.failed == 0 and s.head != 1) s.head + 1 else s.orders,
    failed: if (s.head == 1) 2 else s.failed }
  action remote = all { s.writer != 0,
    if (s.writer == s.owner) s' = child
    else s' = { ...s, writer: 0, staleSuccess: not(s.fence) } }
  action confirm = all { s.phase == "durable",
    s' = { ...s, phase: "ready", confirmed: s.head,
      pin: if (s.failed == s.head) -1 else s.pin } }
  action ack = all { ready or s.phase == "queued", s' = { ...s, feedback: s.head } }
  action duplicate = all { ready, s.receipt > 0, s' = s }

  // Death or ambiguous response stops all new service. Recovery cannot
  // proceed until any outstanding create completed or definitively failed.
  action stop = all { not(stopped), s' = { ...s, phase: "stopped", pin: -1 } }
  action absent = all { stopped, s.writer != 0, s' = { ...s, writer: 0 } }
  action reopen(skipDrain) = all { stopped, skipDrain or s.writer == 0,
    s' = { ...s, phase: "recovering", confirmed: s.head,
      owner: s.owner + 1, fence: true, flushed: false } }
  // A durable owner write and native flush move replay beyond the fence
  // without a new source transaction. Track only the newest such barrier.
  action flush = all { s.phase == "recovering", s.fence,
    s' = { ...s, phase: "ready", flushed: true } }
  action collect = all { ready, s.fence, s.flushed, s' = { ...s, fence: false } }
  // Native snapshots can include an unconfirmed write.
  action begin(skipGate) = all { ready or skipGate, s.pin == -1,
    s' = { ...s, pin: if (s.phase == "memory" or s.phase == "writing") s.head + 1 else s.head } }
  action expire = all { s.pin >= 0, s' = { ...s, pin: -1 } }
  action compact(ignorePin) = all { ready,
    s' = { ...s, oldest: if (ignorePin or s.pin == -1) s.head else s.pin } }

  action step = any {
    queue, submit, upload, remote, confirm, ack, duplicate, stop, absent, reopen(false),
    flush, collect, begin(false), expire, compact(false)
  }
  val safe = and {
    s.head == s.receipt and s.head == s.effects and s.head == s.sales,
    s.orders == (if (s.head < 2) s.head else 1),
    s.failed == (if (s.head < 2) 0 else 2),
    s.feedback <= s.confirmed and s.confirmed <= s.head,
    not(ready) or s.head == s.confirmed,
    s.pin == -1 or (s.oldest <= s.pin and s.pin <= s.confirmed),
    s.fence or s.flushed,
    not(s.staleSuccess),
    s.writer == 0 or (s.writer == s.owner and (stopped or s.phase == "writing"))
  }

  // Replayed by the live binary. Only the absent cases submit on resume.
  action activate = reopen(false).then(flush)
  action commit = queue.then(submit).then(upload).then(remote).then(confirm)
  run beforeTest = init.then(queue).then(submit).then(stop).then(activate).then(commit).then(ack)
    .expect(safe and s.feedback == 1)
  run pendingTest = init.then(queue).then(ack).then(stop).then(activate).then(commit).then(ack)
    .expect(safe and s.feedback == 1)
  run afterTest = init.then(commit).then(stop).then(activate).then(ack)
    .expect(safe and s.feedback == 1)

  run lateTest = init.then(queue).then(submit).then(upload).then(stop).then(remote)
    .then(activate).then(collect)
    .expect(safe and s.head == 1 and s.feedback == 0 and not(s.fence))
  run lostTest = init.then(queue).then(submit).then(upload).then(remote).then(stop)
    .then(activate).then(duplicate).then(ack).expect(safe and s.feedback == 1)
  run droppedTest = init.then(queue).then(submit).then(upload).then(stop).then(absent)
    .then(activate).then(commit).expect(safe and s.head == 1)
  run freezeTest = init.then(begin(false)).then(commit)
    .then(compact(false)).expect(safe and s.pin == 0)
    .then(expire).then(commit).then(commit).then(compact(false)).then(stop).then(activate)
    .expect(safe and s.oldest == 3 and s.orders == 1 and s.failed == 2)

  run earlyAckTest = init.then(queue).then(submit)
    .then(s' = { ...s, feedback: s.head + 1 }).expect(not(safe))
  run earlyReadTest = init.then(queue).then(submit).then(begin(true)).expect(not(safe))
  run tornTest = init.then(queue).then(submit).then(upload)
    .then(s' = { ...child, sales: s.sales }).expect(not(safe))
  run thawTest = init.then(commit).then(commit).then(queue).then(submit).then(upload)
    .then(s' = { ...child, failed: 0, orders: s.head + 1 }).expect(not(safe))
  run doubleTest = init.then(commit)
    .then(s' = { ...s, effects: s.effects + 1 }).expect(not(safe))
  run lostPinTest = init.then(begin(false)).then(commit).then(compact(true)).expect(not(safe))
  run earlyGcTest = init.then(stop).then(reopen(false))
    .then(s' = { ...s, fence: false }).expect(not(safe))
  run staleCreateTest = init.then(queue).then(submit).then(upload).then(stop)
    .then(reopen(true)).then(flush).then(collect).then(remote)
    .expect(s.staleSuccess and not(safe))
}

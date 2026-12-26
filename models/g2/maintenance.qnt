// MS-110 / MS-147 maintenance model. Start with 64 contiguous replay files and
// one certified logical input. Only ordinary activation can append a fence and
// owner WAL. MS-147 adds surviving online head cap (<= 128), online version
// ceiling (<= 8192), 2B recovery work budget (in millions, <= 2000) with
// protected cleanup reserve, and forced compaction continuation.
module maintenance {
  val maxHeads = 128
  val maxVersions = 8192
  val maxRecoveryWork = 2000
  val cleanupWork = 100
  var s: {phase: str, files: int, epoch: int, ownerEpoch: int, pendingEpoch: int, cut: int,
    replay: int, observedEpoch: int, entryFiles: int,
    heads: int, versions: int, workUsed: int}
  action init = s' = {phase: "stopped", files: 64, epoch: 1, ownerEpoch: 1, pendingEpoch: 0,
    cut: 7, replay: 0, observedEpoch: 0, entryFiles: 0,
    heads: 1, versions: 1090, workUsed: 0}
  val stopped = s.phase == "stopped"
  val draining = s.phase == "drain" or s.phase == "flushed"
  action reopen(skipLimit) = all { stopped, s.pendingEpoch == 0, s.files <= 66 or skipLimit,
    s.heads <= maxHeads, s.versions <= maxVersions,
    s' = { ...s, phase: "opening", files: s.files + 1, epoch: s.epoch + 1, pendingEpoch: s.epoch + 1,
      workUsed: 0 } }
  action owner = all { s.pendingEpoch != 0,
    s' = { ...s, pendingEpoch: 0, files: s.files + 1, ownerEpoch: s.pendingEpoch } }
  action interrupt = all { s.phase == "opening" or s.phase == "drain" or s.phase == "ready",
    s' = { ...s, phase: "stopped" } }
  action absent = all { stopped, s.pendingEpoch != 0, s' = { ...s, pendingEpoch: 0 } }
  // Only supervised maintenance on an excluded, verified replay suffix with
  // surviving head, version, and recovery+cleanup work bounds satisfied.
  action drain(epoch, replay, skipExclusion) = all { stopped, s.files > 66, s.files <= 68,
    s.pendingEpoch == 0 or skipExclusion,
    if (epoch == s.epoch and replay == s.cut and
        s.heads <= maxHeads and s.versions <= maxVersions and
        s.workUsed + cleanupWork <= maxRecoveryWork)
      s' = { ...s, phase: "drain", observedEpoch: epoch, epoch: epoch + 1, replay: replay,
        entryFiles: s.files, workUsed: s.workUsed + cleanupWork }
    else s' = { ...s, phase: "blocked" } }
  // Forced compaction after verified drain reduces surviving heads and versions.
  action compact = all { stopped, s.pendingEpoch == 0, s.files == 0,
    s' = { ...s, heads: 1, versions: 1090, workUsed: 0 } }
  // A complete native flush advances the watermark. Neither the source cut
  // nor WAL grows. Close, settle I/O and reconcile before a stock reopen.
  action flush = all { s.phase == "drain",
    s' = { ...s, phase: "flushed", files: 0, ownerEpoch: s.epoch, cut: s.replay } }
  action close(observedOwner) = all { s.phase == "flushed",
    s' = { ...s, phase: if (observedOwner == s.epoch) "stopped" else "blocked" } }
  action ready = all { s.phase == "opening", s.pendingEpoch == 0,
    s' = { ...s, phase: "ready", files: 0 } }
  action step = any { reopen(false), owner, interrupt, absent,
    drain(s.epoch, s.cut, false), compact, flush, close(s.ownerEpoch), ready,
    all { s.phase == "ready", s' = s } }
  val safe = and {
    s.files + (if (s.pendingEpoch != 0) 1 else 0) <= 68, s.cut == 7,
    s.heads >= 0 and s.heads <= maxHeads,
    s.versions >= 0 and s.versions <= maxVersions,
    s.workUsed >= 0 and s.workUsed <= maxRecoveryWork,
    not(draining) or (s.pendingEpoch == 0 and s.observedEpoch + 1 == s.epoch and s.replay == 7 and
      s.files == (if (s.phase == "drain") s.entryFiles else 0)),
    not(s.phase == "ready" or s.phase == "flushed") or
      (s.ownerEpoch == s.epoch and s.files == 0 and s.pendingEpoch == 0)
  }

  action first = init.then(reopen(false)).then(owner).then(interrupt)
  action second = first.then(reopen(false)).then(interrupt)
  action startDrain = drain(s.epoch, s.cut, false)
  action finish = flush.then(close(s.ownerEpoch)).then(reopen(false)).then(owner).then(ready)
  run drain67Test = second.then(absent).then(startDrain).expect(safe and s.files == 67)
    .then(finish).expect(safe and s.phase == "ready")
  run drain68Test = second.then(owner).then(startDrain).expect(safe and s.files == 68)
    .then(finish).expect(safe and s.phase == "ready")
  run interruptedDrainTest = second.then(owner).then(startDrain).then(interrupt)
    .expect(safe and stopped and s.files == 68).then(startDrain).then(finish).expect(safe)
  // Diagnostic only. Interrupted drains carry work, stock reopen resets it.
  // This prices only the model's abstract cleanup, not Rust reconstruction.
  run carriedRetryTest = second.then(owner)
    .then(s' = { ...s, workUsed: maxRecoveryWork - 2 * cleanupWork })
    .then(startDrain).then(interrupt).then(startDrain)
    .expect(safe and draining and s.workUsed == maxRecoveryWork)
    .then(finish).expect(safe and s.phase == "ready" and s.workUsed == 0)
  run carriedRetryShortTest = second.then(owner)
    .then(s' = { ...s, workUsed: maxRecoveryWork - 2 * cleanupWork + 1 })
    .then(startDrain).then(interrupt).then(startDrain)
    .expect(safe and s.phase == "blocked" and s.files == 68 and
      s.workUsed == maxRecoveryWork - cleanupWork + 1)
  run staleEpochTest = second.then(absent).then(drain(2, s.cut, false))
    .expect(safe and s.phase == "blocked")
  run wrongReplayTest = second.then(owner).then(drain(s.epoch, 8, false))
    .expect(safe and s.phase == "blocked")
  run staleCreateTest = second.then(drain(s.epoch, s.cut, true)).then(owner)
    .expect(not(safe) and s.files == 68)
  run ordinaryOverflowTest = second.then(absent).then(reopen(true)).then(owner)
    .expect(not(safe) and s.files == 69)
  run unconfirmedTest = second.then(owner).then(startDrain).then(flush).then(close(s.observedEpoch))
    .expect(safe and s.phase == "blocked")
  run oldOwnerTest = second.then(absent).then(startDrain).then(flush)
    .then(s' = { ...s, ownerEpoch: s.observedEpoch }).expect(not(safe))
  run newWalTest = second.then(absent).then(startDrain)
    .then(s' = { ...s, files: 68 }).expect(not(safe))

  // MS-147 positive schedules: exact version/head/work boundary, forced compaction, cleanup refusal.
  run exactBoundaryDrainTest = second.then(owner)
    .then(s' = { ...s, heads: maxHeads, versions: maxVersions, workUsed: maxRecoveryWork - cleanupWork })
    .then(startDrain).expect(safe and s.workUsed == maxRecoveryWork and s.heads == maxHeads and s.versions == maxVersions)
    .then(flush).then(close(s.ownerEpoch)).then(compact)
    .expect(safe and s.heads == 1 and s.versions == 1090 and s.workUsed == 0)
    .then(reopen(false)).then(owner).then(ready).expect(safe and s.phase == "ready")
  run cleanupReserveRefusalTest = second.then(owner)
    .then(s' = { ...s, workUsed: maxRecoveryWork - cleanupWork + 1 })
    .then(startDrain).expect(safe and s.phase == "blocked")

  // MS-147 negative controls: surviving heads > 128, versions > 8192, recovery work > 2B.
  run survivingHeadsOverflowTest = second.then(owner)
    .then(s' = { ...s, heads: maxHeads + 1 }).expect(not(safe))
  run versionsOverflowTest = second.then(owner)
    .then(s' = { ...s, versions: maxVersions + 1 }).expect(not(safe))
  run recoveryWorkOverflowTest = second.then(owner)
    .then(s' = { ...s, workUsed: maxRecoveryWork + 1 }).expect(not(safe))
}

// MS-148. Project one fixed-size hot key, including its pinned predecessor.
// Keep the older drain schedules independent of this reduced state space.
module lifetime {
  var m: {phase: str, writes: int, opens: int, debt: int, survivors: int,
    pinned: bool, cleanup: int, interrupted: bool, previous: int}

  action init = m' = {phase: "writer", writes: 0, opens: 0, debt: 0, survivors: 1,
    pinned: true, cleanup: 1, interrupted: false, previous: 10}

  // Fair service projection omits idle time. Only a verified return can restart
  // the countdown. One interruption leaves output I/O to reconcile.
  val rank =
    if (m.phase == "writer") 9 - m.debt
    else if (m.phase == "merging") (if (m.interrupted) 4 else 6)
    else if (m.phase == "uncertain") 5
    else if (m.phase == "expired") 3
    else if (m.phase == "selected") 2
    else 1
  action debit = all { m.phase == "writer", m.opens < 3, m.debt < 2, m.cleanup == 1,
    m' = { ...m, writes: m.writes + 1, debt: m.debt + 1, survivors: m.survivors + 1,
      previous: rank } }
  // A legal reopen with too few L0s for a merge can leave no usable credit.
  action noService = all { m.phase == "writer", m.debt == 2,
    m' = { ...m, phase: "limit", previous: rank } }
  // A shared flush can coalesce the intermediate write, never the pinned row.
  action start(shared, refund, omitCleanup) = all { m.phase == "writer", m.debt == 2,
    m' = { ...m, phase: "merging", survivors: if (shared) 2 else m.survivors,
      debt: if (refund) 1 else m.debt, cleanup: if (omitCleanup) 0 else m.cleanup,
      previous: rank } }
  action interrupt = all { m.phase == "merging", not(m.interrupted),
    m' = { ...m, phase: "uncertain", interrupted: true, previous: rank } }
  action reconcile = all { m.phase == "uncertain",
    m' = { ...m, phase: "merging", previous: rank } }
  action expire = all { m.phase == "merging",
    m' = { ...m, phase: "expired", pinned: false, previous: rank } }
  action selectMerge(dropPin, stall) = all { m.phase == "expired" or (dropPin and m.phase == "merging"),
    if (stall) m' = { ...m, previous: rank }
    else m' = { ...m, phase: "selected", survivors: 1, previous: rank } }
  action collect = all { m.phase == "selected", not(m.pinned), m.cleanup == 1,
    m' = { ...m, phase: "settled", cleanup: 0, previous: rank } }
  action verifiedOpen = all { m.phase == "settled",
    m' = { ...m, phase: "writer", opens: m.opens + 1, debt: m.survivors - 1,
      pinned: true, cleanup: 1, interrupted: false, previous: 10 } }

  action step = any { debit, noService, start(false, false, false), start(true, false, false),
    interrupt, reconcile, selectMerge(false, false), expire, collect, verifiedOpen,
    all { m.opens == 3 or m.phase == "limit", m' = m } }
  val safe = and {
    m.debt == m.writes - 2 * m.opens, m.debt >= 0, m.debt <= 2,
    m.survivors >= 1, m.survivors <= m.debt + 1,
    not(m.pinned) or m.debt == 0 or m.survivors >= 2,
    m.cleanup == (if (m.phase == "settled") 0 else 1),
    rank < m.previous
  }

  val funded = safe and m.phase == "writer" and m.debt == 0 and m.opens < 3
  run full = debit.then(debit)
  run finish = expire.then(selectMerge(false, false)).expect(safe and m.debt == 2 and m.survivors == 1)
    .then(collect).expect(safe and m.debt == 2).then(verifiedOpen)
  run returnsTest = init.then(full).then(start(false, false, false)).then(interrupt)
    .expect(safe and m.phase == "uncertain").then(reconcile).then(finish).expect(funded)
    .then(full).then(start(true, false, false)).expect(safe and m.survivors == 2 and m.debt == 2)
    .then(finish).expect(funded and m.opens == 2).then(debit).expect(safe and m.writes == 5)
  run lowL0Test = init.then(full).then(noService)
    .expect(safe and not(funded) and m.debt == 2 and m.survivors == 3)
  run prematureCreditTest = init.then(full).then(start(true, true, false)).expect(not(safe))
  run droppedProtectionTest = init.then(full).then(start(false, false, false))
    .then(selectMerge(true, false)).expect(not(safe))
  run lostCleanupTest = init.then(full).then(start(false, false, true)).expect(not(safe))
  run stalledJobTest = init.then(full).then(start(false, false, false))
    .then(expire).then(selectMerge(false, true)).expect(not(safe))
}

// MS-110 proposal. Start with 64 contiguous replay files and one certified
// logical input. Only ordinary activation can append a fence and owner WAL.
// Files count the replay suffix, not physical inventory after a watermark move.
module maintenance {
  var s: {phase: str, files: int, epoch: int, ownerEpoch: int, pendingEpoch: int, cut: int,
    replay: int, observedEpoch: int, entryFiles: int}
  action init = s' = {phase: "stopped", files: 64, epoch: 1, ownerEpoch: 1, pendingEpoch: 0,
    cut: 7, replay: 0, observedEpoch: 0, entryFiles: 0}
  val stopped = s.phase == "stopped"
  val draining = s.phase == "drain" or s.phase == "flushed"
  action reopen(skipLimit) = all { stopped, s.pendingEpoch == 0, s.files <= 66 or skipLimit,
    s' = { ...s, phase: "opening", files: s.files + 1, epoch: s.epoch + 1, pendingEpoch: s.epoch + 1 } }
  action owner = all { s.pendingEpoch != 0, s' = { ...s, pendingEpoch: 0, files: s.files + 1, ownerEpoch: s.pendingEpoch } }
  action interrupt = all { s.phase == "opening" or s.phase == "drain" or s.phase == "ready",
    s' = { ...s, phase: "stopped" } }
  action absent = all { stopped, s.pendingEpoch != 0, s' = { ...s, pendingEpoch: 0 } }
  // Only supervised maintenance on an excluded, verified replay suffix.
  action drain(epoch, replay, skipExclusion) = all { stopped, s.files > 66, s.files <= 68,
    s.pendingEpoch == 0 or skipExclusion,
    if (epoch == s.epoch and replay == s.cut)
      s' = { ...s, phase: "drain", observedEpoch: epoch, epoch: epoch + 1, replay: replay, entryFiles: s.files }
    else s' = { ...s, phase: "blocked" } }
  // A complete native flush advances the watermark. Neither the source cut
  // nor WAL grows. Close, settle I/O and reconcile before a stock reopen.
  action flush = all { s.phase == "drain",
    s' = { ...s, phase: "flushed", files: 0, ownerEpoch: s.epoch, cut: s.replay } }
  action close(observedOwner) = all { s.phase == "flushed",
    s' = { ...s, phase: if (observedOwner == s.epoch) "stopped" else "blocked" } }
  action ready = all { s.phase == "opening", s.pendingEpoch == 0,
    s' = { ...s, phase: "ready", files: 0 } }
  action step = any { reopen(false), owner, interrupt, absent,
    drain(s.epoch, s.cut, false), flush, close(s.ownerEpoch), ready, all { s.phase == "ready", s' = s } }
  val safe = and {
    s.files + (if (s.pendingEpoch != 0) 1 else 0) <= 68, s.cut == 7,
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
}

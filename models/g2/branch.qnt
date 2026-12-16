// MS-201/B0. One retained W1-G cut, one child, one local delta, five base dependencies.
// Revisions are mathematical integers; the dependency and branch domains are finite.
module branch {
  var rev: int
  var parentCut: int
  var parentReleased: bool
  var parentRefs: Set[int]
  var child: int
  var childCut: int
  var childBaseCut: int
  var childRefs: Set[int]
  var diverged: bool
  var pin: bool
  var retired: Set[int]
  var deleted: Set[int]
  var forkExpected: int
  var forkOutcome: int
  var forkEffects: int
  var forkExpectedAt: int
  var forkSelectedAt: int
  var forkSelectedRetained: bool
  var divergeExpected: int
  var divergeOutcome: int
  var divergeEffects: int
  var divergenceUnresolved: bool
  var divergeExpectedAt: int
  var divergeSelectedAt: int
  var gcDep: int
  var gcExpected: int
  var gcOutcome: int
  var gcEffects: int
  var gcExpectedAt: int
  var gcSelectedAt: int
  var event: str
  var reply: str

  val s = {
    rev: rev, parentCut: parentCut, parentReleased: parentReleased, parentRefs: parentRefs,
    child: child, childCut: childCut, childBaseCut: childBaseCut, childRefs: childRefs,
    diverged: diverged, pin: pin, retired: retired, deleted: deleted,
    forkExpected: forkExpected, forkOutcome: forkOutcome, forkEffects: forkEffects,
    forkExpectedAt: forkExpectedAt, forkSelectedAt: forkSelectedAt,
    forkSelectedRetained: forkSelectedRetained,
    divergeExpected: divergeExpected, divergeOutcome: divergeOutcome,
    divergeEffects: divergeEffects, divergenceUnresolved: divergenceUnresolved,
    divergeExpectedAt: divergeExpectedAt,
    divergeSelectedAt: divergeSelectedAt, gcDep: gcDep, gcExpected: gcExpected,
    gcOutcome: gcOutcome, gcEffects: gcEffects, gcExpectedAt: gcExpectedAt,
    gcSelectedAt: gcSelectedAt
  }
  action move(n, op, result) = all {
    rev' = n.rev, parentCut' = n.parentCut, parentReleased' = n.parentReleased,
    parentRefs' = n.parentRefs, child' = n.child, childCut' = n.childCut,
    childBaseCut' = n.childBaseCut, childRefs' = n.childRefs, diverged' = n.diverged,
    pin' = n.pin, retired' = n.retired, deleted' = n.deleted,
    forkExpected' = n.forkExpected, forkOutcome' = n.forkOutcome,
    forkEffects' = n.forkEffects, forkExpectedAt' = n.forkExpectedAt,
    forkSelectedAt' = n.forkSelectedAt, forkSelectedRetained' = n.forkSelectedRetained,
    divergeExpected' = n.divergeExpected, divergeOutcome' = n.divergeOutcome,
    divergeEffects' = n.divergeEffects, divergenceUnresolved' = n.divergenceUnresolved,
    divergeExpectedAt' = n.divergeExpectedAt,
    divergeSelectedAt' = n.divergeSelectedAt, gcDep' = n.gcDep, gcExpected' = n.gcExpected,
    gcOutcome' = n.gcOutcome, gcEffects' = n.gcEffects,
    gcExpectedAt' = n.gcExpectedAt, gcSelectedAt' = n.gcSelectedAt,
    event' = op, reply' = result
  }
  // Keep the initializer separate: Quint's Apalache translation requires
  // actions used for initialization to be distinct from transition actions.
  action start(n, op, result) = all {
    rev' = n.rev, parentCut' = n.parentCut, parentReleased' = n.parentReleased,
    parentRefs' = n.parentRefs, child' = n.child, childCut' = n.childCut,
    childBaseCut' = n.childBaseCut, childRefs' = n.childRefs, diverged' = n.diverged,
    pin' = n.pin, retired' = n.retired, deleted' = n.deleted,
    forkExpected' = n.forkExpected, forkOutcome' = n.forkOutcome,
    forkEffects' = n.forkEffects, forkExpectedAt' = n.forkExpectedAt,
    forkSelectedAt' = n.forkSelectedAt, forkSelectedRetained' = n.forkSelectedRetained,
    divergeExpected' = n.divergeExpected, divergeOutcome' = n.divergeOutcome,
    divergeEffects' = n.divergeEffects, divergenceUnresolved' = n.divergenceUnresolved,
    divergeExpectedAt' = n.divergeExpectedAt,
    divergeSelectedAt' = n.divergeSelectedAt, gcDep' = n.gcDep, gcExpected' = n.gcExpected,
    gcOutcome' = n.gcOutcome, gcEffects' = n.gcEffects,
    gcExpectedAt' = n.gcExpectedAt, gcSelectedAt' = n.gcSelectedAt,
    event' = op, reply' = result
  }

  val base = Set(1, 2, 3, 4, 5)
  val local = 6
  val deps = Set(1, 2, 3, 4, 5, local)
  val empty = Set()

  def complete(refs) = and {
    refs.contains(1), refs.contains(2), refs.contains(3),
    refs.contains(4), refs.contains(5)
  }
  def baseLive = and {
    not(retired.contains(1)), not(retired.contains(2)), not(retired.contains(3)),
    not(retired.contains(4)), not(retired.contains(5)),
    not(deleted.contains(1)), not(deleted.contains(2)), not(deleted.contains(3)),
    not(deleted.contains(4)), not(deleted.contains(5))
  }
  def reachable(dep) = parentRefs.contains(dep) or childRefs.contains(dep) or
    (pin and base.contains(dep))
  def reachableSafe = and {
    not(reachable(1) and (retired.contains(1) or deleted.contains(1))),
    not(reachable(2) and (retired.contains(2) or deleted.contains(2))),
    not(reachable(3) and (retired.contains(3) or deleted.contains(3))),
    not(reachable(4) and (retired.contains(4) or deleted.contains(4))),
    not(reachable(5) and (retired.contains(5) or deleted.contains(5))),
    not(reachable(local) and (retired.contains(local) or deleted.contains(local)))
  }
  def retainedBase = complete(parentRefs) or pin
  def safe = and {
    (parentReleased and parentRefs == empty) or
      (not(parentReleased) and complete(parentRefs)),
    child.in(Set(0, 1, 2)),
    child != 0 or (childCut == 0 and childBaseCut == 0 and childRefs == empty and not(diverged)),
    child != 2 or (childCut == 0 and childRefs == empty and not(diverged)),
    child != 1 or (complete(childRefs) and childBaseCut == 1 and
      (diverged and childCut == 2 and childRefs.contains(local) or
       not(diverged) and childCut == 1 and not(childRefs.contains(local)))),
    child != 0 and child != 2 or childRefs == empty,
    child != 1 or baseLive,
    forkOutcome != 0 or (forkEffects == 0 and child == 0),
    forkOutcome == 0 or (forkOutcome == 1 and forkEffects == 1 and
      childBaseCut == 1 and forkSelectedRetained and
      forkSelectedAt == forkExpectedAt + 1),
    forkEffects <= 1,
    divergeOutcome != 0 or (divergeEffects == 0 and not(diverged)),
    divergeOutcome == 0 or (divergeOutcome == 1 and divergeEffects == 1 and
      (child == 2 or diverged) and divergeSelectedAt == divergeExpectedAt + 1),
    divergeEffects <= 1,
    not(divergenceUnresolved) or reply.in(Set("lost", "unknown")),
    gcOutcome == 0 or (gcOutcome == 1 and gcEffects == 1 and
      gcSelectedAt == gcExpectedAt + 1 and deleted.contains(gcDep)),
    gcOutcome != 0 or gcEffects == 0,
    gcEffects <= 1,
    deleted.subseteq(retired),
    reachableSafe
  }

  action init = start({
    rev: 0, parentCut: 1, parentReleased: false, parentRefs: base,
    child: 0, childCut: 0, childBaseCut: 0, childRefs: empty, diverged: false,
    pin: false, retired: empty, deleted: empty,
    forkExpected: 0, forkOutcome: 0, forkEffects: 0,
    forkExpectedAt: 0, forkSelectedAt: 0, forkSelectedRetained: false,
    divergeExpected: 0, divergeOutcome: 0, divergeEffects: 0,
    divergenceUnresolved: false,
    divergeExpectedAt: 0, divergeSelectedAt: 0,
    gcDep: 0, gcExpected: 0, gcOutcome: 0, gcEffects: 0,
    gcExpectedAt: 0, gcSelectedAt: 0
  }, "init", "ok")

  action captureFork = move({ ...s, forkExpected: rev }, "readBase", "ok")
  action refreshFork = move({ ...s, forkExpected: rev }, "refreshFork", "ok")
  // The root CAS installs the child descriptor and its complete dependency closure together.
  action fork(lost, skipCas, skipRetention, skipOneDependency) = all {
    if (forkOutcome == 1) move(s, "forkRetry", "ok")
    else if (forkExpected != rev and not(skipCas)) move(s, "staleFork", "stale")
    else if (not(retainedBase) and not(skipRetention)) move(s, "unretainedFork", "conflict")
    else move({ ...s,
      rev: rev + 1, child: 1, childCut: 1, childBaseCut: 1,
      childRefs: if (skipOneDependency) Set(1, 2, 4, 5) else base,
      forkOutcome: 1, forkEffects: forkEffects + 1,
      forkExpectedAt: forkExpected, forkSelectedAt: rev + 1,
      forkSelectedRetained: retainedBase
    }, "fork", if (lost) "lost" else "ok")
  }
  action resolveFork(readable) = all {
    if (reply != "lost") move(s, event, reply)
    else if (readable and forkOutcome == 1) move(s, "resolveFork", "ok")
    else move(s, "unknownFork", "unknown")
  }
  action retryFork = fork(false, false, false, false)

  action captureDivergence = all {
    if (divergenceUnresolved) move(s, "blockedUnknownDivergence", "unknown")
    else move({ ...s, divergeExpected: rev }, "readChild", "ok")
  }
  action refreshDivergence = all {
    if (divergenceUnresolved) move(s, "blockedUnknownDivergence", "unknown")
    else move({ ...s, divergeExpected: rev }, "refreshChild", "ok")
  }
  // `beforeCas` models a lost request that never changed the authoritative root.
  // `divergenceUnresolved` blocks another attempt until a readable root resolves it.
  action diverge(lost, beforeCas, skipCas, skipLocal) = all {
    if (divergenceUnresolved) move(s, "blockedUnknownDivergence", "unknown")
    else if (divergeOutcome == 1) move(s, "divergeRetry", "ok")
    else if (divergeExpected != rev and not(skipCas)) move(s, "staleDivergence", "stale")
    else if (child != 1 or ((retired.contains(local) or deleted.contains(local)) and not(skipLocal)))
      move(s, "blockedDivergence", "conflict")
    else if (beforeCas) move({ ...s, divergenceUnresolved: true }, "lostBeforeDivergence", "lost")
    else move({ ...s, rev: rev + 1, childRefs: childRefs.union(Set(local)),
      childCut: 2, diverged: true, divergeOutcome: 1,
      divergeEffects: divergeEffects + 1, divergenceUnresolved: lost,
      divergeExpectedAt: divergeExpected, divergeSelectedAt: rev + 1
    }, "diverge", if (lost) "lost" else "ok")
  }
  action resolveDivergence(readable) = all {
    if (not(divergenceUnresolved)) move(s, event, reply)
    else if (not(readable)) move({ ...s, divergenceUnresolved: true }, "unknownDivergence", "unknown")
    else if (divergeOutcome == 1 and diverged and child == 1 and childCut == 2)
      move({ ...s, divergenceUnresolved: false }, "resolvedDivergenceApplied", "ok")
    else if (divergeOutcome == 0 and divergeEffects == 0 and not(diverged) and
      rev == divergeExpected)
      move({ ...s, divergenceUnresolved: false }, "confirmedDivergenceAbsent", "retry")
    else move({ ...s, divergenceUnresolved: true }, "unknownDivergence", "unknown")
  }
  // The one modeled intent has a fixed child, local dependency and expected root.
  // Reusing it after absence confirmation is the exact retry; after commit it is idempotent.
  action retryDivergence = diverge(false, false, false, false)
  action drop = all {
    if (child == 1) move({ ...s, rev: rev + 1, child: 2, childCut: 0,
      childRefs: empty, diverged: false
    }, "drop", "ok")
    else move(s, "drop", "conflict")
  }
  action pinBase = all {
    if ((complete(parentRefs) or (child == 1 and complete(childRefs))) and baseLive)
      move({ ...s, rev: rev + 1, pin: true }, "pin", "ok")
    else move(s, "pin", "conflict")
  }
  action unpin = move({ ...s, rev: rev + 1, pin: false }, "unpin", "ok")
  action advanceParent = all {
    if (parentCut == 1) move({ ...s, rev: rev + 1, parentCut: 2 }, "advanceParent", "ok")
    else move(s, "advanceParent", "conflict")
  }
  action expireParent = all {
    if (parentCut > 1 and not(parentReleased))
      move({ ...s, rev: rev + 1, parentReleased: true, parentRefs: empty }, "expireParent", "ok")
    else move(s, "expireParent", "conflict")
  }

  // GC candidates are snapshots. Retirement and collection revalidate at the root CAS.
  action observeGc(dep) = move({ ...s, gcDep: dep, gcExpected: rev,
    gcOutcome: 0, gcEffects: 0, gcExpectedAt: rev, gcSelectedAt: 0
  }, "observeGc", "ok")
  action refreshGc = move({ ...s, gcExpected: rev,
    gcOutcome: 0, gcEffects: 0, gcExpectedAt: rev, gcSelectedAt: 0
  }, "refreshGc", "ok")
  action retire(dep, skipReach) = all {
    if (reachable(dep) and not(skipReach)) move(s, "protectedRetire", "conflict")
    else if (retired.contains(dep) or deleted.contains(dep)) move(s, "retire", "ok")
    else move({ ...s, rev: rev + 1, retired: retired.union(Set(dep)) }, "retire", "ok")
  }
  action collectObserved(skipCas, skipRetired) = all {
    if (gcExpected != rev and not(skipCas)) move(s, "staleCollect", "stale")
    else if (not(retired.contains(gcDep)) and not(skipRetired)) move(s, "unretiredCollect", "conflict")
    else if (deleted.contains(gcDep)) move(s, "collect", "ok")
    else move({ ...s, rev: rev + 1, deleted: deleted.union(Set(gcDep)),
      gcOutcome: 1, gcEffects: gcEffects + 1, gcExpectedAt: gcExpected, gcSelectedAt: rev + 1
    }, "collect", "ok")
  }

  val inductive = and {
    rev.in(Int), parentCut.in(Set(1, 2)), parentReleased.in(Set(false, true)),
    childCut.in(Set(0, 1, 2)), diverged.in(Set(false, true)), pin.in(Set(false, true)),
    childBaseCut.in(Set(0, 1)),
    childRefs.in(deps.powerset()),
    parentRefs.in(Set(empty, base)), retired.in(deps.powerset()), deleted.in(deps.powerset()),
    forkExpected.in(Int), forkOutcome.in(Set(0, 1)), forkEffects.in(Set(0, 1)),
    forkExpectedAt.in(Int), forkSelectedAt.in(Int), forkSelectedRetained.in(Set(false, true)),
    divergeExpected.in(Int), divergeOutcome.in(Set(0, 1)), divergeEffects.in(Set(0, 1)),
    divergenceUnresolved.in(Set(false, true)),
    divergeExpectedAt.in(Int), divergeSelectedAt.in(Int),
    gcDep.in(Set(0, 1, 2, 3, 4, 5, local)), gcExpected.in(Int),
    gcOutcome.in(Set(0, 1)), gcEffects.in(Set(0, 1)),
    gcExpectedAt.in(Int), gcSelectedAt.in(Int),
    event.in(Set("init", "readBase", "refreshFork", "forkRetry", "staleFork", "unretainedFork",
      "fork", "resolveFork", "unknownFork", "readChild", "refreshChild",
      "divergeRetry", "staleDivergence", "blockedDivergence", "diverge",
      "lostBeforeDivergence", "resolvedDivergenceApplied", "confirmedDivergenceAbsent",
      "blockedUnknownDivergence", "unknownDivergence", "drop", "pin",
      "unpin", "advanceParent", "expireParent", "observeGc", "refreshGc", "protectedRetire",
      "retire", "staleCollect", "unretiredCollect", "collect")),
    reply.in(Set("ok", "conflict", "stale", "lost", "retry", "unknown")), safe
  }
  action step = if (divergenceUnresolved) any {
    resolveDivergence(true), resolveDivergence(false), retryDivergence
  } else any {
    captureFork, refreshFork, fork(false, false, false, false),
    resolveFork(true), captureDivergence, refreshDivergence, diverge(false, false, false, false),
    resolveDivergence(true),
    drop, pinBase, unpin, advanceParent, expireParent,
    retire(1, false), retire(2, false), retire(3, false),
    retire(4, false), retire(5, false), retire(local, false),
    observeGc(1), observeGc(2), observeGc(3), observeGc(4), observeGc(5), observeGc(local),
    refreshGc, collectObserved(false, false)
  }

  run forkTest = init.then(captureFork).then(fork(false, false, false, false))
    .expect(child == 1 and complete(childRefs) and safe)
  run divergeTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(diverge(false, false, false, false))
    .expect(child == 1 and childCut == 2 and childRefs.contains(local) and safe)
  run dropTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(diverge(false, false, false, false)).then(drop)
    .expect(child == 2 and childRefs == empty and complete(parentRefs) and safe)
  run ambiguousTest = init.then(captureFork).then(fork(true, false, false, false))
    .then(resolveFork(true)).then(retryFork)
    .expect(child == 1 and forkEffects == 1 and reply == "ok" and safe)
  run staleRetryTest = init.then(captureFork).then(pinBase).then(retryFork)
    .then(refreshFork).then(retryFork)
    .expect(child == 1 and forkEffects == 1 and forkExpectedAt == 1 and safe)
  run forkWinsGcTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(advanceParent).then(expireParent).then(retire(1, false))
    .expect(not(retired.contains(1)) and reply == "conflict" and safe)
  run pinRetainsAfterParentExpiryTest = init.then(pinBase).then(advanceParent).then(expireParent)
    .then(retire(1, false))
    .expect(parentReleased and parentRefs == empty and pin and not(retired.contains(1)) and
      reply == "conflict" and safe)
  run retireWinsForkTest = init.then(captureFork).then(advanceParent).then(expireParent)
    .then(retire(1, false)).then(retryFork)
    .expect(child == 0 and retired.contains(1) and reply == "stale" and safe)
  run cleanupTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(drop).then(advanceParent).then(expireParent).then(retire(1, false))
    .then(observeGc(1)).then(collectObserved(false, false))
    .expect(deleted.contains(1) and child == 2 and safe)
  run refreshGcTest = init.then(advanceParent).then(expireParent).then(retire(1, false))
    .then(observeGc(1)).then(retire(2, false)).then(collectObserved(false, false))
    .then(refreshGc).then(collectObserved(false, false))
    .expect(deleted.contains(1) and reply == "ok" and safe)
  run collectCasTest = init.then(advanceParent).then(expireParent).then(retire(1, false))
    .then(observeGc(1)).then(retire(2, false)).then(collectObserved(true, false))
    .expect(not(safe))
  run staleDivergenceRetryTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(pinBase).then(diverge(false, false, false, false))
    .then(refreshDivergence).then(diverge(false, false, false, false))
    .expect(diverged and divergeEffects == 1 and divergeExpectedAt == 2 and safe)
  run ambiguousDivergenceTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(diverge(true, false, false, false))
    .then(resolveDivergence(true)).then(retryDivergence)
    .expect(diverged and divergeEffects == 1 and reply == "ok" and safe)
  run ambiguousDivergenceBeforeCasTest = init.then(captureFork)
    .then(fork(false, false, false, false)).then(captureDivergence)
    .then(diverge(true, true, false, false)).then(resolveDivergence(true))
    .then(retryDivergence)
    .expect(diverged and divergeEffects == 1 and divergeExpectedAt == 1 and
      reply == "ok" and safe)
  run divergenceAbsentReadbackNoEffectTest = init.then(captureFork)
    .then(fork(false, false, false, false)).then(captureDivergence)
    .then(diverge(true, true, false, false)).then(resolveDivergence(true))
    .expect(not(diverged) and divergeOutcome == 0 and divergeEffects == 0 and
      rev == 1 and reply == "retry" and safe)
  run unreadableDivergenceReadbackTest = init.then(captureFork)
    .then(fork(false, false, false, false)).then(captureDivergence)
    .then(diverge(true, false, false, false)).then(resolveDivergence(false))
    .then(retryDivergence)
    .expect(diverged and divergenceUnresolved and divergeEffects == 1 and
      rev == 2 and reply == "unknown" and safe)

  action badDrop = move({ ...s, child: 2, childCut: 0, childRefs: empty,
    parentRefs: empty
  }, "drop", "ok")
  action duplicateForkEffect = move({ ...s, forkEffects: forkEffects + 1 }, "forkRetry", "ok")
  action duplicateDivergenceEffect = move({ ...s, divergeEffects: divergeEffects + 1 }, "divergeRetry", "ok")
  action falseAcknowledgeUnknownDivergence = move(s, event, "ok")
  // One-guard mutants: every run must reach a named safety violation.
  run missingClosureTest = init.then(captureFork)
    .then(fork(false, false, false, true))
    .expect(not(safe) and childRefs == Set(1, 2, 4, 5))
  run staleCasTest = init.then(captureFork).then(pinBase)
    .then(fork(false, true, false, false)).expect(not(safe))
  run unretainedBaseTest = init.then(captureFork).then(advanceParent).then(expireParent)
    .then(refreshFork).then(fork(false, false, true, false)).expect(not(safe))
  run resurrectionTest = init.then(captureFork).then(advanceParent).then(expireParent)
    .then(retire(1, false)).then(refreshFork).then(fork(false, false, true, false)).expect(not(safe))
  run retireReachableTest = init.then(retire(1, true)).expect(not(safe))
  run pinOnlyRetireTest = init.then(pinBase).then(advanceParent).then(expireParent)
    .then(retire(1, true)).expect(not(safe) and pin and parentReleased and
      parentRefs == empty and retired.contains(1))
  run collectUnretiredTest = init.then(advanceParent).then(expireParent).then(observeGc(1))
    .then(collectObserved(false, true)).expect(not(safe))
  run badDropTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(badDrop).expect(not(safe))
  run duplicateForkTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(duplicateForkEffect).expect(not(safe))
  run duplicateDivergenceTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(diverge(false, false, false, false))
    .then(duplicateDivergenceEffect).expect(not(safe))
  run falseAckDivergenceTest = init.then(captureFork)
    .then(fork(false, false, false, false)).then(captureDivergence)
    .then(diverge(true, false, false, false)).then(resolveDivergence(false))
    .then(falseAcknowledgeUnknownDivergence)
    .expect(not(safe) and divergenceUnresolved and reply == "ok")
  run divergenceCasTest = init.then(captureFork).then(fork(false, false, false, false))
    .then(captureDivergence).then(pinBase).then(diverge(false, false, true, false)).expect(not(safe))
  run divergenceRetiredLocalTest = init.then(retire(local, false)).then(captureFork)
    .then(fork(false, false, false, false)).then(captureDivergence)
    .then(diverge(false, false, false, true)).expect(not(safe))
}

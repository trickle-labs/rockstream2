// MS-120 / MS-147 bounded lifecycle: one active binding, build, reader and owner.
// MS-147 extends this model with keyed b'B' snapshot pairing, Plan::Indexed lock,
// conservative online version-debt ledger (ONLINE_VERSIONS = 8192), and verified
// compaction continuation without weakening MS-120 guarantees.
module lifecycle {
  val maxSuffix = 1
  val capacity = 6
  // Exact MS-147 Gate-2 version-debt constants (docs/planning/ms147.md §6).
  val maxVersions = 8192
  val seedVersions = 1090
  val bControlVersions = 1025
  val ordinaryDataVersions = 129
  val inlineCancelVersions = 1153
  val fullCycleVersions = 2694
  val indexedPlan = 1
  var s: { owner:int, rev:int, active:int, activeRows:int, activeImage:int,
    nextOp:int, lastOp:int, outcome:str, effects:int,
    pending:bool, op:int, target:int, parent:int, plan:int,
    startSeq:int, startImage:int, startRows:int, retained:int,
    candidateSeq:int, candidateImage:int, candidateRows:int, workOwner:int,
    verified:bool, proofOwner:int, proofRev:int, proofSeq:int, proofImage:int,
    proofRows:int, proofParent:int, proofPlan:int,
    selectedSeq:int, selectedImage:int, selectedRows:int, selectedOwner:int, selectedParent:int,
    sourceSeq:int, sourceImage:int, sourceRows:int,
    buildPin:bool, reserve:int, used:int,
    bCount:int, bOp:int, bCorrupt:bool,
    versionsUsed:int, indexedLocked:bool,
    reader:bool, readerGen:int, readerCut:int, readerRows:int,
    retired:int, deleted:int, reply:str }

  action init = s' = { owner:1, rev:0, active:1, activeRows:10, activeImage:0,
    nextOp:2, lastOp:0, outcome:"none", effects:0,
    pending:false, op:0, target:0, parent:0, plan:indexedPlan,
    startSeq:0, startImage:0, startRows:0, retained:0,
    candidateSeq:0, candidateImage:0, candidateRows:0, workOwner:0,
    verified:false, proofOwner:0, proofRev:-1, proofSeq:-1, proofImage:-1,
    proofRows:0, proofParent:0, proofPlan:0,
    selectedSeq:-1, selectedImage:-1, selectedRows:0, selectedOwner:0, selectedParent:0,
    sourceSeq:0, sourceImage:0, sourceRows:10,
    buildPin:false, reserve:0, used:1,
    bCount:0, bOp:0, bCorrupt:false,
    versionsUsed:seedVersions, indexedLocked:true,
    reader:false, readerGen:0, readerCut:0, readerRows:0,
    retired:0, deleted:0, reply:"" }

  val proofFresh = and { s.verified, s.proofOwner == s.owner, s.proofRev == s.rev,
    s.proofSeq == s.sourceSeq, s.proofImage == s.sourceImage,
    s.proofRows == s.sourceRows and s.candidateRows == s.sourceRows,
    s.proofParent == s.active, s.proofPlan == s.plan }
  action admit(op, expected, omitReserve) = all {
    if (not(s.pending) and op == s.nextOp and op > s.active and expected == s.active and
        // Funds one retained transaction, the next source transaction and terminal write,
        // plus conservative full MS-147 inline-cancel version cycle (2,694 <= 8,192).
        s.used + 1 + maxSuffix + 1 + 1 <= capacity and
        s.versionsUsed + fullCycleVersions <= maxVersions)
      s' = { ...s, rev:s.rev+1, lastOp:op, nextOp:op+1, outcome:"pending", effects:0,
        pending:true, op:op, target:op, parent:expected,
        plan:if (s.indexedLocked) indexedPlan else s.plan,
        startSeq:s.sourceSeq, startImage:s.sourceImage, startRows:s.sourceRows, retained:0,
        candidateSeq:s.sourceSeq, candidateImage:s.sourceImage, candidateRows:s.sourceRows,
        workOwner:s.owner, verified:false, buildPin:true, reserve:if (omitReserve) 0 else 1,
        used:s.used+1,
        bCount:s.sourceRows, bOp:op,
        versionsUsed:s.versionsUsed + bControlVersions,
        reply:"admitted" }
    else s' = { ...s, reply:"rejected" }
  }
  action backfill(who) = all { s.pending and who == s.owner,
    s' = { ...s, candidateSeq:s.startSeq, candidateImage:s.startImage,
      candidateRows:s.startRows, workOwner:who, verified:false, reply:"backfilled" } }
  action catchup(who) = all { s.pending and who == s.owner,
    s' = { ...s, candidateSeq:s.sourceSeq, candidateImage:s.sourceImage,
      candidateRows:s.sourceRows, workOwner:who, verified:false, reply:"caught-up" } }
  action verify(who) = all { s.pending and who == s.owner and
    s.candidateSeq == s.sourceSeq and s.candidateImage == s.sourceImage and
    s.candidateRows == s.sourceRows,
    s' = { ...s, verified:true, workOwner:who, proofOwner:who, proofRev:s.rev,
      proofSeq:s.sourceSeq, proofImage:s.sourceImage, proofRows:s.sourceRows,
      proofParent:s.active, proofPlan:s.plan, reply:"verified" } }
  // Keep a complete suffix transaction, or accept it with funded cancellation
  // and atomic b'B' tombstone retirement.
  action sourceCommit(rows) = all { s.pending,
    if (s.retained < maxSuffix and s.used + 1 + s.reserve <= capacity and
        s.versionsUsed + ordinaryDataVersions + (maxSuffix - s.retained - 1) * ordinaryDataVersions + inlineCancelVersions <= maxVersions)
      s' = { ...s, rev:s.rev+1, sourceSeq:s.sourceSeq+1, sourceImage:s.sourceImage+1,
        sourceRows:rows, activeRows:rows, activeImage:s.sourceImage+1,
        retained:s.retained+1, used:s.used+1,
        versionsUsed:s.versionsUsed + ordinaryDataVersions,
        reply:"source-committed" }
    else if (s.reserve == 1 and s.used + 2 <= capacity and
        s.versionsUsed + inlineCancelVersions <= maxVersions)
      s' = { ...s, rev:s.rev+1, sourceSeq:s.sourceSeq+1, sourceImage:s.sourceImage+1,
        sourceRows:rows, activeRows:rows, activeImage:s.sourceImage+1, retained:0,
        pending:false, outcome:"cancelled-capacity", effects:s.effects+1,
        buildPin:false, reserve:0, used:s.used+2, verified:false,
        bCount:0, bOp:0,
        versionsUsed:s.versionsUsed + inlineCancelVersions,
        reply:"source-and-cancel" }
    else s' = { ...s, reply:"blocked" }
  }
  action activate(who) = all {
    if (s.pending and who == s.owner and proofFresh and s.buildPin and s.reserve == 1 and
        s.versionsUsed + bControlVersions <= maxVersions)
      s' = { ...s, rev:s.rev+1, active:s.target, activeRows:s.candidateRows,
        activeImage:s.candidateImage, pending:false, outcome:"selected", effects:s.effects+1,
        buildPin:false, reserve:0, retained:0, selectedSeq:s.proofSeq,
        selectedImage:s.proofImage, selectedRows:s.proofRows, selectedOwner:s.proofOwner, selectedParent:s.proofParent,
        used:s.used+1,
        bCount:0, bOp:0,
        versionsUsed:s.versionsUsed + bControlVersions,
        retired:if (s.reader and s.readerGen == s.active) s.active else 0,
        deleted:if (s.reader and s.readerGen == s.active) s.deleted else s.active,
        reply:"selected" }
    else s' = { ...s, reply:"stale-or-fenced" }
  }
  // Mutation: bypass proof freshness; current rows can still be equal.
  action activateIgnoringProof(who) = all { s.pending and who == s.owner,
    s' = { ...s, rev:s.rev+1, active:s.target, activeRows:s.candidateRows,
      activeImage:s.candidateImage, pending:false, outcome:"selected", effects:s.effects+1,
      buildPin:false, reserve:0, retained:0, selectedSeq:s.proofSeq,
      selectedImage:s.proofImage, selectedRows:s.proofRows, selectedOwner:s.proofOwner, selectedParent:s.proofParent,
      bCount:0, bOp:0,
      deleted:s.active, reply:"selected" } }
  action lateCompletion = all { not(s.pending) and s.outcome == "cancelled",
    s' = { ...s, active:s.target, outcome:"selected", effects:s.effects+1,
      selectedSeq:s.proofSeq, selectedImage:s.proofImage, reply:"late-selected" } }
  action cancel(op) = all { s.pending and op == s.op and s.reserve == 1 and s.used+1 <= capacity and
    s.versionsUsed + bControlVersions <= maxVersions,
    s' = { ...s, rev:s.rev+1, pending:false, outcome:"cancelled", effects:s.effects+1,
      buildPin:false, reserve:0, retained:0, verified:false, used:s.used+1,
      bCount:0, bOp:0,
      versionsUsed:s.versionsUsed + bControlVersions,
      reply:"cancelled" } }
  action restart = all { s.pending or s.outcome == "selected",
    s' = { ...s, owner:s.owner+1, rev:s.rev+1,
      candidateSeq:if (s.pending) s.startSeq else s.candidateSeq,
      candidateImage:if (s.pending) s.startImage else s.candidateImage,
      candidateRows:if (s.pending) s.startRows else s.candidateRows,
      workOwner:s.owner+1, verified:false, proofRev:-1,
      reader:false, readerGen:0, readerCut:0, readerRows:0, reply:"restarted" } }
  // Forced compaction + fresh verified reopen resets surviving version debt and object slots.
  action compactReopen = all { not(s.pending),
    s' = { ...s, owner:s.owner+1, rev:s.rev+1, workOwner:s.owner+1,
      verified:false, proofRev:-1, used:1, versionsUsed:seedVersions,
      reader:false, readerGen:0, readerCut:0, readerRows:0, reply:"compacted-reopen" } }
  action staleStep(who, bypass) = all { s.pending,
    if (who == s.owner or bypass)
      s' = { ...s, candidateSeq:s.sourceSeq, candidateImage:s.sourceImage,
        candidateRows:s.sourceRows, workOwner:who, verified:false, reply:"step" }
    else s' = { ...s, reply:"stale-owner" } }
  action loseReply = all { s.outcome != "none", s' = { ...s, reply:"lost" } }
  action resolve(op) = all { op == s.lastOp and s.outcome != "none" and s.outcome != "pending",
    s' = { ...s, reply:s.outcome } }
  action duplicateTerminal(op) = all { op == s.lastOp and s.outcome == "selected",
    s' = { ...s, effects:s.effects+1, reply:"selected-again" } }

  action beginRead = all { s.active != 0 and not(s.reader),
    s' = { ...s, reader:true, readerGen:s.active, readerCut:s.sourceSeq,
      readerRows:s.activeRows, reply:"reader-pinned" } }
  action releaseRead = all { s.reader,
    s' = { ...s, reader:false, readerGen:0, readerCut:0, readerRows:0, reply:"released" } }
  action drop(op, expected) = all { not(s.pending) and op == s.nextOp and
    expected == s.active and s.active != 0 and s.used+1 <= capacity and
    s.versionsUsed + 1 <= maxVersions,
    s' = { ...s, rev:s.rev+1, active:0, activeRows:0, activeImage:s.sourceImage,
      lastOp:op, nextOp:op+1, outcome:"dropped", effects:1, used:s.used+1,
      versionsUsed:s.versionsUsed + 1,
      retired:if (s.reader and s.readerGen == s.active) s.active else 0,
      deleted:if (s.reader and s.readerGen == s.active) s.deleted else s.active,
      reply:"dropped" } }
  action collect(ignoreProtection) = all {
    if (s.retired != 0 and (ignoreProtection or not(s.reader and s.readerGen == s.retired)))
      s' = { ...s, deleted:s.retired, retired:0, reply:"collected" }
    else s' = { ...s, reply:"retained" }
  }

  val safe = and {
    s.nextOp > s.lastOp, s.used <= capacity,
    s.versionsUsed >= 0 and s.versionsUsed <= maxVersions,
    not(s.bCorrupt),
    not(s.indexedLocked) or s.plan == indexedPlan,
    s.active == 0 or (s.active != s.deleted and s.activeRows == s.sourceRows and
      s.activeImage == s.sourceImage),
    not(s.pending) or (s.buildPin and s.reserve == 1 and s.op == s.lastOp and
      s.target == s.op and s.parent == s.active and s.retained == s.sourceSeq-s.startSeq and
      s.retained >= 0 and s.retained <= maxSuffix and s.used+s.reserve <= capacity and
      s.bCount == s.startRows and s.bOp == s.op and
      s.versionsUsed + (maxSuffix - s.retained) * ordinaryDataVersions + inlineCancelVersions <= maxVersions),
    s.pending or (not(s.buildPin) and s.reserve == 0 and s.retained == 0 and s.bCount == 0 and s.bOp == 0),
    s.workOwner == s.owner or not(s.pending),
    not(s.reader) or s.readerGen != s.deleted,
    s.effects <= 1,
    not(s.outcome == "selected") or (s.active == s.target and
      s.activeImage == s.sourceImage and s.activeRows == s.sourceRows and
      s.selectedSeq == s.sourceSeq and s.selectedImage == s.sourceImage and
      s.selectedRows == s.sourceRows and s.selectedOwner > 0 and s.selectedParent == s.parent),
    not(s.outcome == "cancelled" or s.outcome == "cancelled-capacity") or
      (not(s.pending) and not(s.buildPin) and s.active == s.parent),
    not(s.outcome == "dropped") or s.active == 0,
    not(s.reply == "selected") or s.outcome == "selected",
    not(s.reply == "cancelled") or s.outcome == "cancelled"
  }

  action step = any { admit(s.nextOp, s.active, false), backfill(s.owner),
    catchup(s.owner), verify(s.owner), sourceCommit(s.sourceRows), activate(s.owner),
    cancel(s.op), restart, compactReopen, staleStep(s.owner, false), beginRead, releaseRead,
    drop(s.nextOp, s.active), collect(false), resolve(s.lastOp), all { s' = s } }

  run buildPinTest = init.then(admit(2, 1, false)).expect(safe and s.buildPin and s.startSeq == 0 and s.bCount == 10 and s.bOp == 2)
    .then(sourceCommit(10)).expect(safe and s.retained == 1 and s.pending and s.bCount == 10)
  run retentionTest = init.then(admit(2, 1, false)).then(sourceCommit(10)).then(sourceCommit(11))
    .expect(safe and s.sourceSeq == 2 and s.outcome == "cancelled-capacity" and
      s.active == 1 and not(s.buildPin) and s.reserve == 0 and s.bCount == 0 and s.bOp == 0)
  run equalRowsStaleTest = init.then(admit(2, 1, false)).then(catchup(1)).then(verify(1))
    .then(sourceCommit(10)).expect(safe and s.activeRows == s.sourceRows and s.proofRows == s.sourceRows)
    .then(activate(1)).expect(safe and s.pending and s.active == 1 and s.reply == "stale-or-fenced")
    .then(catchup(1)).then(verify(1)).then(activate(1))
    .expect(safe and s.active == 2 and s.outcome == "selected" and s.bCount == 0)
  run restartOwnerTest = init.then(admit(2, 1, false)).then(sourceCommit(11)).then(backfill(1))
    .then(restart).then(staleStep(1, false)).expect(safe and s.owner == 2 and s.reply == "stale-owner")
    .then(backfill(2)).then(catchup(2)).then(verify(2)).then(activate(2))
    .expect(safe and s.active == 2 and s.selectedOwner == 2 and s.bCount == 0)
  run cancelTest = init.then(admit(2, 1, false)).then(cancel(2))
    .expect(safe and s.active == 1 and s.outcome == "cancelled" and not(s.buildPin) and s.bCount == 0)
  run lostReplyTest = init.then(admit(2, 1, false)).then(catchup(1)).then(verify(1))
    .then(activate(1)).then(loseReply).then(restart).then(resolve(2))
    .expect(safe and s.reply == "selected" and s.effects == 1 and s.active == 2)
  run dropProtectionTest = init.then(beginRead).then(drop(2, 1)).then(collect(false))
    .expect(safe and s.active == 0 and s.reader and s.readerGen == 1 and s.deleted != 1)
    .then(releaseRead).then(collect(false)).expect(safe and s.deleted == 1)
  run recreateTest = init.then(drop(2, 1)).then(admit(3, 0, false)).then(catchup(1))
    .then(verify(1)).then(activate(1)).expect(safe and s.active == 3 and s.target == 3 and s.plan == indexedPlan)

  // MS-147 positive schedules: two-cycle version ledger exhaustion + refusal + forced compaction continuation.
  run versionDebtRefusalTest = init
    // Charge two full worst-case cycles (1090 + 2*2694 = 6478 <= 8192); 3rd cycle (9172 > 8192) refused.
    .then(s' = { ...s, versionsUsed: seedVersions + 2 * fullCycleVersions })
    .expect(safe and s.versionsUsed == 6478)
    .then(admit(2, 1, false))
    .expect(safe and s.reply == "rejected" and not(s.pending) and s.bCount == 0)
  run forcedCompactionContinuationTest = init
    .then(s' = { ...s, versionsUsed: seedVersions + 2 * fullCycleVersions })
    .then(admit(2, 1, false)).expect(safe and s.reply == "rejected")
    .then(compactReopen).expect(safe and s.versionsUsed == seedVersions)
    .then(admit(2, 1, false)).expect(safe and s.reply == "admitted" and s.bCount == 10 and s.bOp == 2)
    .then(catchup(2)).then(verify(2)).then(activate(2))
    .expect(safe and s.active == 2 and s.bCount == 0 and s.plan == indexedPlan)

  // Deliberate guard removals: each trace must reach not(safe).
  run staleEqualBypassTest = init.then(admit(2, 1, false)).then(catchup(1)).then(verify(1))
    .then(sourceCommit(10)).then(activateIgnoringProof(1)).expect(not(safe))
  run staleOwnerBypassTest = init.then(admit(2, 1, false)).then(restart)
    .then(staleStep(1, true)).expect(not(safe))
  run retentionGapTest = init.then(admit(2, 1, false)).then(sourceCommit(10))
    .then(s' = { ...s, sourceSeq:s.sourceSeq+1, retained:s.retained+1,
      sourceImage:s.sourceImage+1, activeImage:s.sourceImage+1 }).expect(not(safe))
  run missingTerminalReserveTest = init.then(admit(2, 1, true)).expect(not(safe))
  run duplicateTerminalTest = init.then(admit(2, 1, false)).then(catchup(1)).then(verify(1))
    .then(activate(1)).then(loseReply).then(duplicateTerminal(2)).expect(not(safe))
  run lateCompletionTest = init.then(admit(2, 1, false)).then(cancel(2))
    .then(lateCompletion).expect(not(safe))
  run dropPinnedTest = init.then(beginRead).then(drop(2, 1)).then(collect(true)).expect(not(safe))
  run earlyActivationTest = init.then(admit(2, 1, false)).then(activateIgnoringProof(1)).expect(not(safe))
  run wrongParentBypassTest = init.then(admit(2, 1, false)).then(catchup(1)).then(verify(1))
    .then(s' = { ...s, proofParent:0 }).then(activateIgnoringProof(1)).expect(not(safe))

  // MS-147 negative controls: missing/extra/corrupt b'B' keys, version-debt overflow, Indexed downgrade.
  run missingBKeyTest = init.then(admit(2, 1, false))
    .then(s' = { ...s, bCount: s.bCount - 1 }).expect(not(safe))
  run extraBKeyTest = init.then(admit(2, 1, false)).then(cancel(2))
    .then(s' = { ...s, bCount: 1, bOp: 2 }).expect(not(safe))
  run corruptBKeyTest = init.then(admit(2, 1, false))
    .then(s' = { ...s, bCorrupt: true }).expect(not(safe))
  run versionOverflowBypassTest = init
    .then(s' = { ...s, versionsUsed: maxVersions + 1 }).expect(not(safe))
  run indexedPlanDowngradeTest = init
    .then(s' = { ...s, plan: 0 }).expect(not(safe))
}

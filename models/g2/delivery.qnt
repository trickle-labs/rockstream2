// MS-140 bounded delivery abstraction. Publication selects complete group
// versions; delivery controls only protect, replay, acknowledge and collect them.
module delivery {
  val maxLag = 3
  val maxHead = 5

  var s: { now:int, owner:int, auth:int,
    input:int, head:int, imageA:int, imageB:int, publishedMask:int,
    pending:bool, candidate:int, stagedA:bool, stagedB:bool,
    floor:int, historyGap:bool,
    active:bool, protected:bool, slotGen:int, generationFloor:int,
    slotAuth:int, start:int, startA:int, startB:int,
    cursor:int, applied:int, snapshotSent:bool, snapshotAcked:bool,
    frame:int, frameStage:int, readyAck:bool, readyPos:int,
    lastAckPos:int, lastAckGen:int, lastAckMask:int,
    ackEffects:int, ackReplyLost:bool, rejects:int,
    lease:int, hard:int, expired:bool,
    pin:bool, pinCut:int, leaked:bool }

  action init = s' = { now:0, owner:1, auth:1,
    input:0, head:0, imageA:0, imageB:7, publishedMask:3,
    pending:false, candidate:0, stagedA:false, stagedB:false,
    floor:0, historyGap:false,
    active:false, protected:false, slotGen:0, generationFloor:0,
    slotAuth:0, start:0, startA:0, startB:7,
    cursor:-1, applied:-1, snapshotSent:false, snapshotAcked:false,
    frame:0, frameStage:0, readyAck:false, readyPos:0,
    lastAckPos:0, lastAckGen:0, lastAckMask:3,
    ackEffects:0, ackReplyLost:false, rejects:0,
    lease:0, hard:0, expired:false,
    pin:false, pinCut:0, leaked:false }

  val slotCut = if (s.active and s.protected)
    (if (s.snapshotAcked) s.cursor else s.start) else s.head
  val pinFloor = if (s.pin) s.pinCut else s.head
  val protectCut = if (slotCut < pinFloor) slotCut else pinFloor
  val nextCursor = if (s.readyAck) s.readyPos else slotCut
  val expiresAtSelect = s.active and s.input-nextCursor > maxLag
  val cursorOnlyLag = s.head-(if (s.readyAck) s.readyPos else s.cursor) <= maxLag

  action register = all { not(s.active),
    s' = { ...s, active:true, protected:true,
      slotGen:s.generationFloor+1, generationFloor:s.generationFloor+1,
      slotAuth:s.auth, start:s.head, startA:s.imageA, startB:s.imageB,
      cursor:-1, applied:-1, snapshotSent:false, snapshotAcked:false,
      frame:0, frameStage:0, readyAck:false,
      ackReplyLost:false,
      lease:s.now+2, hard:s.now+4, expired:false } }
  action snapshot = all { s.active and s.protected and not(s.snapshotSent),
    s' = { ...s, snapshotSent:true } }
  action snapshotAck = all { s.active and s.protected and s.snapshotSent and
      not(s.snapshotAcked) and s.slotAuth == s.auth and s.now < s.lease and s.now < s.hard,
    s' = { ...s, snapshotAcked:true, cursor:s.start, applied:s.start } }

  action source = all { not(s.pending) and s.input == s.head and s.head < maxHead,
    s' = { ...s, input:s.head+1, pending:true, candidate:s.head+1,
      stagedA:false, stagedB:false } }
  action stageA = all { s.pending and not(s.stagedA), s' = { ...s, stagedA:true } }
  // B is unchanged in this fixture, but its empty frame is still part of the group.
  action stageB = all { s.pending and not(s.stagedB), s' = { ...s, stagedB:true } }
  action selectPublication = all { s.pending and s.stagedA and s.stagedB,
    s' = { ...s, head:s.input, imageA:s.input, imageB:s.imageB,
      publishedMask:3, pending:false, stagedA:false, stagedB:false,
      cursor:if (s.active and s.readyAck) s.readyPos else s.cursor,
      frame:if (s.readyAck or expiresAtSelect) 0 else s.frame,
      frameStage:if (s.readyAck or expiresAtSelect) 0 else s.frameStage,
      readyAck:false,
      active:if (expiresAtSelect) false else s.active,
      protected:if (expiresAtSelect) false else s.protected,
      expired:s.expired or expiresAtSelect } }

  action pullTail = all { s.active and s.protected and s.snapshotAcked and
      s.slotAuth == s.auth and s.now < s.lease and s.now < s.hard and
      s.frameStage == 0 and not(s.readyAck) and s.cursor < s.head,
    s' = { ...s, frame:s.cursor+1, frameStage:1 } }
  action memberA = all { s.active and s.protected and s.slotAuth == s.auth and
      s.frameStage == 1 and s.frame == s.cursor+1,
    s' = { ...s, frameStage:2 } }
  action memberB = all { s.active and s.protected and s.slotAuth == s.auth and
      s.frameStage == 2 and s.frame == s.cursor+1,
    s' = { ...s, frameStage:3 } }
  action endFrame = all { s.active and s.protected and s.slotAuth == s.auth and
      s.frameStage == 3 and s.frame == s.cursor+1,
    s' = { ...s, frameStage:4 } }
  action apply = all { s.active and s.protected and s.slotAuth == s.auth and
      s.frameStage == 4 and s.frame == s.cursor+1,
    s' = { ...s, applied:if (s.frame > s.applied) s.frame else s.applied,
      readyAck:true, readyPos:s.frame } }
  action acknowledge = all { s.active and s.protected and s.slotAuth == s.auth and
      s.now < s.lease and s.now < s.hard and s.readyAck and
      s.frameStage == 4 and s.readyPos == s.cursor+1,
    s' = { ...s, cursor:s.readyPos, lastAckPos:s.readyPos,
      lastAckGen:s.slotGen, lastAckMask:3, ackEffects:s.ackEffects+1,
      readyAck:false, frame:0, frameStage:0,
      ackReplyLost:false } }
  action loseAckReply = all { s.ackEffects > 0 and not(s.ackReplyLost),
    s' = { ...s, ackReplyLost:true } }
  action retryAck(generation, pos) = all {
    if (s.ackReplyLost and pos == s.lastAckPos and generation == s.lastAckGen and
        s.active and s.slotGen == generation and s.slotAuth == s.auth)
      s' = { ...s, ackReplyLost:false }
    else if (generation != s.slotGen or (s.ackReplyLost and pos != s.lastAckPos))
      s' = { ...s, rejects:s.rejects+1 }
    else s' = s }

  action renew = all { s.active and s.protected and s.slotAuth == s.auth and
      s.now < s.lease and s.now < s.hard,
    s' = { ...s, lease:if (s.now+2 < s.hard) s.now+2 else s.hard } }
  action renewAtExpiry = all { not(s.active) and s.expired, s' = s }
  action tick = all { s.now < s.hard+1,
    if (s.active and (s.now+1 >= s.lease or s.now+1 >= s.hard))
      s' = { ...s, now:s.now+1, active:false, protected:false,
        expired:true, frame:0, frameStage:0, readyAck:false }
    else s' = { ...s, now:s.now+1 } }
  action cancel = all { s.active, s' = { ...s, active:false, protected:false,
    frame:0, frameStage:0, readyAck:false } }
  action restart = s' = { ...s, owner:s.owner+1,
    snapshotSent:if (s.snapshotAcked) s.snapshotSent else false,
    frame:0, frameStage:0, readyAck:false }
  action revoke = all { s.active, s' = { ...s, auth:s.auth+1,
    active:false, protected:false, pin:false, frame:0, frameStage:0,
    readyAck:false } }

  action pinRead = all { not(s.pin), s' = { ...s, pin:true, pinCut:s.head } }
  action releasePin = all { s.pin, s' = { ...s, pin:false } }
  action collect = all { if (s.floor < protectCut)
      s' = { ...s, floor:s.floor+1 }
    else s' = s }

  // Deliberate guard removals. Each witness must make safe false.
  action releaseEarly = all { s.active,
    s' = { ...s, protected:false, floor:s.head } }
  action dropHistory = all { s.active and s.protected,
    s' = { ...s, historyGap:true } }
  action acknowledgePartialGroup = all { s.active and s.frameStage == 2,
    s' = { ...s, cursor:s.frame, lastAckPos:s.frame, lastAckGen:s.slotGen, lastAckMask:1,
      readyAck:false, frame:0, frameStage:0, ackEffects:s.ackEffects+1 } }
  action releaseStaleAuthorization = all { not(s.active) and s.slotAuth != s.auth,
    s' = { ...s, leaked:true } }
  action selectPartialGroup = all { s.pending and s.stagedA and not(s.stagedB),
    s' = { ...s, head:s.input, imageA:s.input, publishedMask:1,
      pending:false, stagedA:false } }

  val safe = and {
    s.input == s.head or s.pending,
    not(s.pending) or (s.input == s.candidate and s.candidate == s.head+1),
    s.head <= maxHead and s.floor <= s.head,
    s.slotGen <= s.generationFloor,
    not(s.active) or s.slotGen == s.generationFloor,
    s.publishedMask == 3 and s.imageA == s.head and s.imageB == 7,
    not(s.active) or (s.protected and s.slotAuth == s.auth and
      s.now < s.lease and s.now < s.hard and s.cursor >= -1 and s.cursor <= s.head and
      s.head-nextCursor <= maxLag and s.applied >= s.cursor and
      s.applied <= s.cursor+1 and
      not(s.historyGap) and s.floor <= slotCut),
    not(s.snapshotAcked) or (s.snapshotSent and s.cursor >= s.start and
      s.startA == s.start and s.startB == 7),
    s.frameStage == 0 or (s.active and s.protected and s.frame == s.cursor+1 and
      s.frameStage >= 1 and s.frameStage <= 4),
    not(s.readyAck) or (s.active and s.frameStage == 4 and s.readyPos == s.frame),
    s.cursor <= s.head and s.lastAckMask == 3,
    not(s.pin) or (s.pinCut >= s.floor and s.pinCut <= s.head),
    not(s.leaked)
  }

  action step = any { register, snapshot, snapshotAck, source, stageA, stageB,
    selectPublication, pullTail, memberA, memberB, endFrame, apply, acknowledge, loseAckReply,
    retryAck(s.slotGen, s.lastAckPos), renew, renewAtExpiry, tick, cancel, restart, revoke, pinRead, releasePin, collect, all { s' = s } }

  run deliveryTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .expect(safe and s.readyAck and s.cursor == 0 and s.frame == 1)
    .then(acknowledge).expect(safe and s.cursor == 1 and s.imageA == 1 and s.imageB == 7)

  run responsiveLagTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .expect(safe and s.head == 2 and s.cursor == 1 and s.active and not(s.readyAck))
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .expect(safe and s.head == 4 and s.cursor == 1 and s.active)

  run disconnectedExpiryTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .expect(safe and s.head == 4 and s.expired and not(s.active))

  run lostReplyReplayTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .then(acknowledge).then(loseAckReply).then(retryAck(1, 1))
    .expect(safe and s.cursor == 1 and s.ackEffects == 1 and not(s.ackReplyLost))

  run restartReplayTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(restart)
    .expect(safe and s.cursor == 0 and s.frameStage == 0 and s.owner == 2)
    .then(pullTail).expect(safe and s.frame == 1 and s.frameStage == 1)
    .then(memberA).then(memberB).then(endFrame).then(apply).then(acknowledge)
    .expect(safe and s.cursor == 1)

  run expiryRenewalRaceTest = init.then(register).then(tick).then(renew)
    .then(tick).then(tick).expect(safe and s.now == s.lease and not(s.active))
    .then(renewAtExpiry).expect(safe and s.lease == 3 and not(s.active) and s.expired)

  run pinCollectionTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(pinRead).then(cancel).then(source).then(stageA).then(stageB).then(selectPublication)
    .then(collect).expect(safe and s.pin and s.floor == 0)
    .then(releasePin).then(collect).expect(safe and s.floor == 1)

  run generationRestartTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .then(acknowledge).then(loseAckReply).then(restart).then(cancel).then(register)
    .then(retryAck(1, 1))
    .expect(safe and s.slotGen == 2 and s.owner == 2 and s.cursor == -1 and
      s.rejects == 1 and not(s.ackReplyLost) and s.ackEffects == 1)

  run cancelDuringDeliveryTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(cancel)
    .expect(safe and not(s.active) and s.frameStage == 0)
    .then(register).expect(safe and s.slotGen == 2 and s.start == 1)

  run registerAtNonzeroCutTest = init.then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(register).expect(safe and s.start == 3 and s.cursor == -1 and not(cursorOnlyLag))
    .then(snapshot).then(snapshotAck).expect(safe and s.cursor == 3)

  run appliedAckRestartReplayTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .then(restart).expect(safe and s.cursor == 0 and not(s.readyAck) and s.frameStage == 0)
    .then(pullTail).then(memberA).then(memberB).then(endFrame).then(apply)
    .then(acknowledge).expect(safe and s.cursor == 1 and s.applied == 1 and s.ackEffects == 1)

  run earlyReleaseTest = init.then(register).then(snapshot).then(releaseEarly)
    .expect(not(safe))
  run missingHistoryTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(dropHistory).expect(not(safe))
  run partialGroupAckTest = init.then(register).then(snapshot).then(snapshotAck)
    .then(source).then(stageA).then(stageB).then(selectPublication)
    .then(pullTail).then(memberA)
    .then(acknowledgePartialGroup).expect(not(safe))
  run staleAuthorizationTest = init.then(register).then(revoke)
    .then(releaseStaleAuthorization).expect(not(safe))
  run prematureVisibilityTest = init.then(source).then(stageA).then(selectPartialGroup)
    .expect(not(safe))
}

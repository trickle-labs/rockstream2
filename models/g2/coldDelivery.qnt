// MS-148. One recovered live generation, initially two or three cuts behind.
// Start after READY. Durable phase survives, the old inbox and timer do not.
// Project another slot's blocking write separately from serviceable time.
module coldDelivery {
  var s: { lag:int, snapshot:bool, pending:bool, barrier:bool, recovered:bool,
    wall:int, until:int, service:int, polled:int, queued:bool, closed:bool,
    tailPaid:bool, admitted:bool }

  action boot(lag, snapshot, pending) = s' = {
    lag:lag, snapshot:snapshot, pending:pending, barrier:false, recovered:true,
    wall:0, until:0, service:0, polled:-1, queued:false, closed:false,
    tailPaid:false, admitted:false }
  action init = {
    nondet lag = Set(2,3).oneOf()
    nondet snap = Bool.oneOf()
    nondet build = Bool.oneOf()
    boot(lag,snap,build)
  }
  // Resolve with the terminal grant. Only ordinary work can fund a barrier.
  action resolve = all { s.pending, s' = { ...s, pending:false } }
  action checkpoint = all { not(s.pending), not(s.barrier), s.lag == 3,
    s' = { ...s, barrier:true, recovered:false, until:s.wall+2000 } }
  // The first safe change from two to three does not retire recovery protection.
  action third = all { s.lag == 2, not(s.closed), s.recovered,
    s' = { ...s, lag:3 } }

  val live = s.barrier and not(s.closed) and s.lag == 3
  action elapse(n) = all { live, s.service < n,
    s' = { ...s, wall:s.wall+n-s.service, service:n } }
  action blockingWrite = all { live, s.wall < s.until,
    s' = { ...s, wall:s.wall+2100, until:s.until+2100 } }
  action submit = all { live, s.wall < s.until, not(s.queued),
    s' = { ...s, queued:true } }
  // A poll before a pause cannot certify an empty inbox afterwards.
  action poll = all { live, not(s.queued), s' = { ...s, polled:s.wall } }
  action retryReceipt = all { live, not(s.snapshot), s' = s }
  action service(funded) = all { live, s.queued,
    if (not(funded)) s' = s
    else if (s.snapshot) s' = { ...s, snapshot:false, queued:false, recovered:false,
      until:s.wall+2000, service:0, polled:-1 }
    else s' = { ...s, lag:2, queued:false, recovered:false, tailPaid:true } }
  // Revocation, cancellation or proven age expiry can end protection.
  action retire = all { s.barrier, s' = { ...s, closed:true, queued:false } }
  val permit = s.barrier and (s.closed or s.tailPaid or s.polled >= s.until)
  action advance = all { permit, s' = { ...s, admitted:true } }
  action step = any { all { not(s.admitted), any { resolve, checkpoint, third,
    elapse(1998), elapse(1999), elapse(2000), elapse(2001), blockingWrite, submit,
    poll, service(true), service(false), retryReceipt, retire, advance } }, s'=s }

  val safe = and {
    not(s.barrier and s.pending),
    not(live) or s.until-s.wall == 2000-s.service,
    not(s.tailPaid) or (not(s.snapshot) and s.lag == 2),
    not(s.admitted) or (s.barrier and (s.closed or s.tailPaid or
      (s.service >= 2000 and not(s.queued) and s.polled >= s.until)))
  }

  run paused = boot(2,false,true).then(third).expect(not(permit))
    .then(resolve).expect(not(permit)).then(checkpoint)
    .then(elapse(1998)).then(poll).then(elapse(1999)).then(submit).then(elapse(2001))
  run preemptedTest = paused.expect(safe and not(permit))
    .then(service(false)).expect(s.queued and not(permit))
    .then(service(true)).then(advance).expect(safe and s.tailPaid)
  run secondOpportunityTest = boot(3,true,false).then(checkpoint)
    .then(submit).then(service(true)).expect(not(s.snapshot) and not(permit))
    .then(elapse(1999)).then(blockingWrite).then(retryReceipt).then(submit)
    .expect(safe and s.until == 4100 and s.queued and not(permit))
    .then(service(true)).then(advance).expect(safe and s.tailPaid)
  run disconnectedTest = boot(2,false,false).then(third).then(checkpoint)
    .then(elapse(2000)).expect(not(permit)).then(poll).then(advance)
    .expect(safe and not(s.tailPaid))
  run revokeTest = paused.then(retire).then(advance).expect(safe and not(s.tailPaid))
  run stalePollTest = paused.then(s'={ ...s, admitted:true }).expect(not(safe))
  run pendingBarrierTest = boot(3,true,true)
    .then(s'={ ...s, barrier:true, until:2000 }).expect(not(safe))
  run duplicateTimerTest = boot(3,false,false).then(checkpoint).then(elapse(1999))
    .then(s'={ ...s, until:3999 }).expect(not(safe))
}

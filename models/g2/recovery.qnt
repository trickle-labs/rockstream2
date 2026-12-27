// MS-148. One inherited Running job in one separately paid stock command.
// Isolate the final output PUT. Prefix includes both claims and prior work.
// Reserve a synthetic three-PUT release and normal close, never GC or cleanup.
module recovery {
  val part = 141383
  val closing = 25897
  var r: { phase:str, waited:int, activation:int, unchanged:bool, bytes:int, puts:int,
    sends:int, failed:bool, selected:bool, prefix:int }

  action inspect(wait, active, same) = r' = { phase:"inspect", waited:wait,
    activation:active, unchanged:same, bytes:0, puts:0, sends:0, failed:false,
    selected:false, prefix:0 }
  action init = {
    nondet wait = Set(8000,8001,8002).oneOf()
    nondet active = Set(5272,11998,11999,12000).oneOf()
    nondet same = Bool.oneOf()
    inspect(wait,active,same)
  }
  // Positively excluded and settled. Re-read the parent after waiting.
  val timed = r.waited > 8000 and r.activation < 12000 and r.waited+r.activation < 20000
  pure def fits(puts, bytes) = puts+3 <= 25 and bytes+closing <= 786432
  action claim(puts,bytes) = all { r.phase == "inspect",
    if (timed and r.unchanged and fits(puts,bytes))
      r' = { ...r, phase:"running", puts:puts, bytes:bytes, prefix:bytes }
    else r' = { ...r, phase:"refused" } }
  action offer = all { r.phase == "running",
    if (fits(r.puts+1,r.bytes+part))
      r' = { ...r, phase:"outstanding", sends:r.sends+1, bytes:r.bytes+part,
        puts:r.puts+1 }
    else r' = { ...r, phase:"stopped" } }
  // A lost response can leave orphan output. Only a selected merge replaces input.
  action settle(status) = all { r.phase == "outstanding",
    r' = { ...r, phase:"stopped", failed:status != "selected", selected:status == "selected" } }
  action close = all { r.phase == "stopped",
    r' = { ...r, phase:"closed", puts:r.puts+3, bytes:r.bytes+closing } }
  action step = any { claim(21,619152), claim(22,760535), claim(21,619153),
    claim(22,760536), offer, settle("lost"), settle("rejected"), settle("selected"), close, r'=r }
  val safe = and {
    r.puts == 0 or (r.unchanged and r.waited >= 8001 and r.activation <= 11999
      and r.waited+r.activation <= 19999),
    r.phase == "closed" or (r.puts <= 22 and r.bytes <= 760535),
    r.puts <= 25 and r.bytes <= 786432,
    r.sends <= 1 and r.bytes == r.prefix+r.sends*141383+(if (r.phase == "closed") closing else 0),
    not(r.failed) or (not(r.selected) and Set("stopped","closed").contains(r.phase)),
    not(r.selected) or r.sends == 1
  }

  run start = inspect(8001,11998,true).then(claim(21,619152)).then(offer)
  run selectedTest = start.then(settle("selected")).then(close)
    .expect(safe and r.selected and r.puts == 25 and r.bytes == 786432)
  run lostTest = start.then(settle("lost")).then(close)
    .expect(safe and r.failed and r.bytes == 786432 and r.puts == 25)
  run deniedTest = inspect(8001,5272,true).then(claim(22,760535)).then(offer)
    .expect(safe and r.bytes+part == 901918 and r.puts == 22 and r.sends == 0)
    .then(close).expect(safe and r.bytes == 786432 and r.puts == 25)
  run shortTest = inspect(8001,5272,true).then(claim(21,619153)).then(offer)
    .then(close).expect(safe and r.sends == 0 and r.puts == 24)
  run waitTest = inspect(8000,5272,true).then(claim(21,619152))
    .expect(safe and r.phase == "refused" and r.puts == 0)
  run timeoutTest = inspect(8001,11999,true).then(claim(21,619152))
    .expect(safe and r.phase == "refused" and r.puts == 0)
  run staleTest = inspect(8001,5272,false).then(claim(21,619152))
    .expect(safe and r.phase == "refused" and r.puts == 0)
  run rescheduleTest = start.then(settle("rejected"))
    .then(r'={ ...r, phase:"running" }).expect(not(safe))
  run refundTest = start.then(settle("lost"))
    .then(r'={ ...r, bytes:r.bytes-part }).expect(not(safe))
  run spendCloseTest = start.then(r'={ ...r, bytes:r.bytes+1 }).expect(not(safe))
}

// Guard projections. All quantities are mathematical integers. This does
// not supply the producer certificates or prove policy enforcement.
module preflight {
  var x:int
  var y:int
  action init = {
    nondet a = Int.oneOf()
    nondet b = Int.oneOf()
    all { x'=a, y'=b }
  }
  action step = init
  action point(a,b) = all { x'=a, y'=b }

  // P is measured before fencing. Fixed work already includes cleanup.
  def funded(drain) = 2000000000-210773846-339269010-x >=
    27864636+2*198861728+(if (drain) 248265744 else 0)
  // High first drain, no previous interruption. Ordinary (120/5 MiB),
  // two cleanup grants (8/1 MiB), drain (62/3.5 MiB), future opens.
  def room(future) = x+190+64*future < 768 and y+9961472+4194304*future < 50331648
  // x local spendable WAL IDs, y global IDs net of lookup and successor.
  val canAppend = x >= 1 and y >= 1
  // R(33,v,n) minus R(18,1024,n). x is max(1, bit_length(n)).
  val priceDelta = 15*(8+121+11*x)+5*(y-1024)
  val safe = and {
    (x >= 1 and x <= 13 and y >= 0 and y <= 64) implies priceDelta <= -720,
    funded(false) == (x <= 1024369052),
    funded(true) == (x <= 776103308),
    room(5) == (x <= 257 and y < 19398656),
    canAppend implies (x-1 >= 0 and y-1 >= 0)
  }
  run salesTest = point(13,64).expect(safe and priceDelta == -720)
    .then(point(13,1024)).expect(priceDelta > 0)
  run stockTest = point(1024369052,0).expect(safe and funded(false))
    .then(point(x+1,0)).expect(safe and not(funded(false)))
  run drainTest = point(776103308,0).expect(safe and funded(true))
    .then(point(x+1,0)).expect(safe and not(funded(true)))
  run highTest = point(257,19398655).expect(safe and room(5))
    .then(point(258,0)).expect(safe and room(4) and not(room(5)))
    .then(point(0,19398656)).expect(safe and room(4) and not(room(5)))
  run lastLowTest = point(7*3-2-2-16,100-81-2-16).expect(safe and canAppend)
    .then(point(x-1,y-1)).expect(safe and not(canAppend))
  run cancellationTest = point(1,111-108-2-1).expect(safe and not(canAppend))
    .then(point(x,y+1)).expect(safe and canAppend)
}

// Proposed opt-in only. Deployment evidence controls future operations.
// It cannot restore discarded samples or determine committed rights.
module custody {
  val history = Set("dedicated","noLookup","noRetention","clockBound","sameReader","consent")
  val access = Set("exclusive","settled","closedOpeners","qualified","supportsDisabled","policy","priced")
  val required = history.union(access)
  var evidence:Set[str]
  var samples:bool
  var cleared:bool
  var open:bool

  action inspect(flags) = all { evidence'=flags, samples'=true, cleared'=false, open'=false }
  action init = {
    nondet flags = required.powerset().oneOf()
    inspect(flags)
  }
  action claim = all { not(open), history.subseteq(evidence), access.subseteq(evidence),
    samples'=false, cleared'=true, open'=true, evidence'=evidence }
  // Lose authority on policy loss, including on the first cold restart.
  action lose(flag) = all { flag.in(evidence), evidence'=evidence.exclude(Set(flag)),
    samples'=samples, cleared'=cleared, open'=false }
  action step = any { claim, lose("policy"), lose("qualified"), lose("closedOpeners"),
    all { evidence'=evidence, samples'=samples, cleared'=cleared, open'=open } }
  val safe = and { samples != cleared, not(open) or (cleared and evidence == required) }

  run policyLossTest = inspect(required).then(claim).then(lose("policy"))
    .expect(safe and not(open) and not(samples))
  run downgradeTest = inspect(required).then(claim).then(lose("qualified"))
    .then(all { open'=true, samples'=samples, cleared'=cleared, evidence'=evidence })
    .expect(not(safe))
  run retentionTest = inspect(required.exclude(Set("noRetention")))
    .then(all { open'=true, samples'=false, cleared'=true, evidence'=evidence })
    .expect(not(safe))
}

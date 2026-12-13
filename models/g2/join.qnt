// INV-01: fix a pair of rows satisfying a fixed join predicate. All four
// multiplicities are symbolic mathematical integers, including retractions.
module join {
  var a: int
  var b: int
  var da: int
  var db: int

  action init = {
    nondet left = Int.oneOf()
    nondet right = Int.oneOf()
    nondet dl = Int.oneOf()
    nondet dr = Int.oneOf()
    all { a' = left, b' = right, da' = dl, db' = dr }
  }
  action step = init

  pure def linearTerms(l, r, dl, dr) = dl * r + l * dr
  pure def batchChange(l, r, dl, dr) = (l + dl) * (r + dr) - l * r
  // pair_term probes old right on a left change and new left on a right change.
  val pairTerm = da * b + (a + da) * db
  val deltaLaw = and {
    batchChange(a, b, da, db) == linearTerms(a, b, da, db) + da * db,
    pairTerm == batchChange(a, b, da, db)
  }

  // Same insert/retract pair as omitted_cross_term_fixed_replay.
  run omittedTest = all { a' = 0, b' = 1, da' = 1, db' = -1 }
    .expect(deltaLaw and batchChange(a, b, da, db) != linearTerms(a, b, da, db))
}

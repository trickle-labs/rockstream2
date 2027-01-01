#!/bin/sh
# Focused proof lane. Cargo replays the committed witnesses in ordinary CI.
set -eu
cd "$(dirname "$0")"
models=$PWD
quint=${QUINT:-quint}
repo=$(CDPATH= cd -- "$models/../.." && pwd)
QUINT_HOME=${QUINT_HOME:-${XDG_CACHE_HOME:-${HOME:?}/.cache}/rockstream/quint}
export QUINT_HOME
APALACHE_VERSION=0.63.0 "$repo/scripts/ensure-apalache-cache.sh"
test "$("$quint" --version)" = "0.35.1-rockstream.2" || {
    echo "expected Quint 0.35.1-rockstream.2" >&2
    exit 1
}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(
    cd "$work"
    "$quint" test "$models/pending.qnt" --backend typescript --seed 557 --out-itf '{test}.json'
    for control in fork skip stale missing replace wrongKey duplicate falseAck noPoison; do
        test -s "${control}Test.json" || { echo "missing control: $control" >&2; exit 1; }
    done
    for seed in 558 559 560; do
        "$quint" test "$models/pending.qnt" --backend typescript --match generatedTest \
            --seed "$seed" --out-itf "seed$seed.json"
    done
    python3 "$models/project.py" . > pending.traces
    diff -u "$models/pending.traces" pending.traces
    "$quint" verify "$models/pending.qnt" --inductive-invariant inductive --invariant safety \
        --apalache-version 0.63.0
    "$quint" test "$models/native.qnt" --backend typescript --seed 557 --out-itf 'native-{test}.json'
    for control in late lost dropped freeze earlyAck earlyRead torn thaw double lostPin earlyGc staleCreate; do
        test -s "native-${control}Test.json" || { echo "missing native case: $control" >&2; exit 1; }
    done
    python3 "$models/native.py" > native.traces
    diff -u "$models/native.traces" native.traces
    "$quint" verify "$models/native.qnt" --max-steps 14 --invariant safe \
        --apalache-version 0.63.0
    "$quint" test "$models/reconstruction.qnt" --backend typescript --seed 557 \
        --out-itf 'reconstruction-{test}.json'
    for case in full lost absent seedAndFirstUpdate seedLostBefore seedLostAfter compactedHead \
        omit delete overwrite early earlyConfirm double fence local \
        seedMissingKey seedExtraKey seedSwappedKey seedDigestMismatch \
        seedCountMismatch seedBytesMismatch seedRetainedSeq2 wrongFormat; do
        test -s "reconstruction-${case}Test.json" || { echo "missing reconstruction case: $case" >&2; exit 1; }
    done
    python3 "$models/reconstruction.py" > reconstruction.traces
    diff -u "$models/reconstruction.traces" reconstruction.traces
    "$quint" verify "$models/reconstruction.qnt" --invariant safe --max-steps 12 \
        --apalache-version 0.63.0
    for model in replacement maintenance; do
        "$quint" test "$models/$model.qnt" --backend typescript --seed 557 --out-itf "${model}-{test}.json"
        "$quint" run "$models/$model.qnt" --backend typescript --invariant safe \
            --max-samples 1000 --max-steps 20 --seed 557 --verbosity 1
    done
    for case in committed retry absent late lostReply selectedSlotLoss lostSlot \
        failedCandidate staleEpoch foreignStore staleParent foreignOperation conflictingOperation \
        reseed replay expired conflict oldIncarnation foreignInput bypassLineage wrongPayload \
        wrongParent wrongOperation missingGap torn thaw wrongFrozen wrongHealthy \
        earlyFeedback earlyRead duplicate omitted; do
        test -s "replacement-${case}Test.json" || { echo "missing replacement case: $case" >&2; exit 1; }
    done
    for case in drain67 drain68 interruptedDrain carriedRetry carriedRetryShort staleEpoch wrongReplay staleCreate \
        ordinaryOverflow unconfirmed oldOwner newWal \
        exactBoundaryDrain cleanupReserveRefusal survivingHeadsOverflow \
        versionsOverflow recoveryWorkOverflow; do
        test -s "maintenance-${case}Test.json" || { echo "missing maintenance case: $case" >&2; exit 1; }
    done
    "$quint" test "$models/maintenance.qnt" --main lowRecovery --backend typescript --seed 557 \
        --out-itf 'lowRecovery-{test}.json'
    for case in continuation exhausted short exact reset lostCleanup extraSlot stealRetry carried prefix; do
        test -s "lowRecovery-${case}Test.json" || { echo "missing Low case: $case" >&2; exit 1; }
    done
    "$quint" run "$models/maintenance.qnt" --main lowRecovery --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 14 --seed 557 --verbosity 1
    "$quint" verify "$models/maintenance.qnt" --main lowRecovery --invariant safe --max-steps 14 \
        --apalache-version 0.63.0
    "$quint" test "$models/maintenance.qnt" --main privateBuild --backend typescript --seed 557 \
        --out-itf "privateBuild-{test}.json"
    "$quint" run "$models/maintenance.qnt" --main privateBuild --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 16 --seed 557 --verbosity 1
    "$quint" verify "$models/maintenance.qnt" --main privateBuild --invariant safe --max-steps 16 \
        --apalache-version 0.63.0
    for case in active anti pending adjacent oldOrder oldAnti genuineOverflow missingTail reversedTail; do
        test -s "privateBuild-${case}Test.json" || { echo "missing private copy case: $case" >&2; exit 1; }
    done
    "$quint" test "$models/maintenance.qnt" --main lifetime --backend typescript --seed 557 \
        --out-itf 'lifetime-{test}.json'
    for case in returns lowL0 prematureCredit droppedProtection lostCleanup stalledJob; do
        test -s "lifetime-${case}Test.json" || { echo "missing lifetime case: $case" >&2; exit 1; }
    done
    "$quint" run "$models/maintenance.qnt" --main lifetime --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 27 --seed 557 --verbosity 1
    "$quint" verify "$models/maintenance.qnt" --main lifetime --invariant safe --max-steps 27 \
        --apalache-version 0.63.0
    "$quint" test "$models/lifecycle.qnt" --backend typescript --seed 557 --out-itf 'lifecycle-{test}.json'
    for case in buildPin retention equalRowsStale restartOwner cancel lostReply \
        dropProtection recreate versionDebtRefusal forcedCompactionContinuation \
        staleEqualBypass staleOwnerBypass retentionGap \
        missingTerminalReserve duplicateTerminal lateCompletion dropPinned earlyActivation \
        wrongParentBypass missingBKey extraBKey corruptBKey \
        versionOverflowBypass indexedPlanDowngrade; do
        test -s "lifecycle-${case}Test.json" || { echo "missing lifecycle case: $case" >&2; exit 1; }
    done
    "$quint" run "$models/lifecycle.qnt" --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 20 --seed 557 --verbosity 1
    "$quint" test "$models/delivery.qnt" --backend typescript --seed 557 \
        --out-itf 'delivery-{test}.json'
    for case in delivery responsiveLag disconnectedExpiry lostReplyReplay restartReplay expiryRenewalRace \
        pinCollection generationRestart cancelDuringDelivery registerAtNonzeroCut \
        appliedAckRestartReplay earlyRelease missingHistory \
        partialGroupAck staleAuthorization prematureVisibility; do
        test -s "delivery-${case}Test.json" || { echo "missing delivery case: $case" >&2; exit 1; }
    done
    "$quint" run "$models/delivery.qnt" --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 20 --seed 557 --verbosity 1
    "$quint" test "$models/delivery.qnt" --main immutableGrant --backend typescript --seed 557 \
        --out-itf 'immutableGrant-{test}.json'
    for case in exactGrantExpiry delayedGrant delayedAck coldAckAndReacquire coldAckBeforeEviction stickyClockLoss \
        lateRenewMutant restoreGrantMutant dropReceiptMutant; do
        test -s "immutableGrant-${case}Test.json" || { echo "missing immutable grant case: $case" >&2; exit 1; }
    done
    "$quint" run "$models/delivery.qnt" --main immutableGrant --backend typescript --invariant safe \
        --max-samples 1000 --max-steps 20 --seed 557 --verbosity 1
    "$quint" test "$models/branch.qnt" --backend typescript --seed 557 --out-itf '{test}.json'
    test -s ambiguousDivergenceTest.json || { echo "missing B0 ambiguous divergence trace" >&2; exit 1; }
    test -s ambiguousDivergenceBeforeCasTest.json || { echo "missing B0 pre-CAS divergence retry trace" >&2; exit 1; }
    test -s divergenceAbsentReadbackNoEffectTest.json || { echo "missing B0 unchanged-root no-effect trace" >&2; exit 1; }
    test -s unreadableDivergenceReadbackTest.json || { echo "missing B0 unknown divergence readback trace" >&2; exit 1; }
    test -s pinRetainsAfterParentExpiryTest.json || { echo "missing B0 pin-retention trace" >&2; exit 1; }
    test -s compactionTest.json || { echo "missing B0 compaction trace" >&2; exit 1; }
    test -s checkpointAcceptedRetryTest.json || { echo "missing B0 checkpoint retry trace" >&2; exit 1; }
    test -s checkpointConflictingRetryTest.json || { echo "missing B0 conflicting source retry trace" >&2; exit 1; }
    test -s checkpointRecoveryFirstUpdateTest.json || { echo "missing B0 checkpoint first-update trace" >&2; exit 1; }
    test -s checkpointPinFloorRejectedTest.json || { echo "missing B0 checkpoint pin-floor trace" >&2; exit 1; }
    test -s checkpointFutureResultFloorRejectedTest.json || { echo "missing B0 future result-floor rejection trace" >&2; exit 1; }
    test -s checkpointPinAdmissionRejectedTest.json || { echo "missing B0 pin admission trace" >&2; exit 1; }
    test -s checkpointGcCleanupIdempotentTest.json || { echo "missing B0 checkpoint cleanup trace" >&2; exit 1; }
    test -s unobservedCompactionRejectedTest.json || { echo "missing B0 unobserved compaction rejection trace" >&2; exit 1; }
    test -s retiredCompactionTargetTest.json || { echo "missing B0 retired-target rejection trace" >&2; exit 1; }
    test -s staleCompactionCandidateTest.json || { echo "missing B0 stale compaction candidate trace" >&2; exit 1; }
    test -s compactionPreservesReferencesTest.json || { echo "missing B0 compaction reference-preservation trace" >&2; exit 1; }
    test -s compactionPinRetentionAfterParentExpiryTest.json || { echo "missing B0 post-compaction pin-retention trace" >&2; exit 1; }
    for control in \
        missingClosure staleCas unretainedBase resurrection retireReachable pinOnlyRetire \
        collectUnretired collectCas badDrop duplicateFork duplicateDivergence \
        divergenceCas divergenceRetiredLocal falseAckDivergence staleCompactionCas \
        compactionPinOnlyRetire compactionRetiredTarget compactionOutcomeGuard \
        compactionMissingObservation checkpointCursorBinding \
        checkpointResultBaseBinding checkpointPinFloorBypass \
        checkpointPinAdmissionBypass checkpointFutureResultFloor; do
        test -s "${control}Test.json" || { echo "missing B0 control: $control" >&2; exit 1; }
    done
    "$quint" verify "$models/branch.qnt" --inductive-invariant inductive --invariant safe \
        --apalache-version 0.63.0
    "$quint" test "$models/join.qnt" --backend typescript --seed 557 --out-itf '{test}.json'
    test -s omittedTest.json
    "$quint" verify "$models/join.qnt" --invariant deltaLaw --max-steps 0 \
        --apalache-version 0.63.0
)
case "${1-}" in
    --proofs-only) exit 0 ;;
    "") ;;
    *) echo "usage: $0 [--proofs-only]" >&2; exit 2 ;;
esac
replay=tests::pending::replay_pending_publication
cargo test --locked --offline -p rock-runtime --lib "$replay" -- --exact --format pretty > "$work/replay.log" || {
    cat "$work/replay.log"
    exit 1
}
cat "$work/replay.log"
grep -Fxq "test $replay ... ok" "$work/replay.log" || {
    echo "missing successful Rust replay" >&2
    exit 1
}
cargo test --locked --offline -p g1-verify --test join_sql_histories

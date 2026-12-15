# G3a entry Kubernetes smoke — sanitized qualification record

Date: 2026-12-15

The maintainer accepted the bounded chart installation and sequential restart/recovery evidence within this scope. The intended recovery model preserves Silo's authoritative object state while replacing Rockstream's ephemeral pod-local state; the smoke below exercises that model.

## Scope and identity

- Integrated chart revision: `e120ee9facd6bf60fa56c66f105b7ec4ee244090` (PR #625).
- Rockstream image: `rockstream2:g3a-298e0ab`, built from `298e0ab7f7a692f6af77dbe6edd937931b16b1b5`. PR #625 changed only Helm files; Dockerfile, lockfile, crates, and fixtures are unchanged between those revisions.
- Fresh task cluster: `rockstream-g3a-20261215-9cf21247`, created with k3d v5.9.0 / K3s v1.35.5+k3s1, one server capped at 2 GiB, no agents.
- The maintainer confirmed the previously exposed cluster was deleted. No prior cluster context or kubeconfig was inspected or used. The new kubeconfig is task-local with mode 0600.
- No Azure, Azurite, or external provider was used. The initial preflight stopped before Rockstream SQL; the corrected W1-G execution is recorded below.

## Preflight and stop

- Host disk before cluster: 428 GiB free. Docker Desktop memory: 16 GiB. Docker reported no running containers before creation.
- New node reported arm64, 2,147,483 KiB capacity; initial Docker node usage was about 942 MiB / 2 GiB, with MemoryPressure and DiskPressure both false.
- Helm installed the Silo test profile into namespace `g3a-9cf21247`. Its Silo PVC bound successfully; the pinned Silo and curl images pulled, Silo reached its startup probe, and the idempotent bucket init container completed with exit code 0.
- Rockstream remained in ImagePullBackOff before container creation. Exact message: `failed to pull and unpack image "docker.io/library/rockstream2:g3a-298e0ab": no matching platform` (containerd image inspection identified the imported image as `linux/amd64`, while the node is `arm64`). The pod UID was `8577a52e-2bc1-439b-aa75-e345723d3e36`.
- No Rockstream process, READY line, authenticated SQL, or W1-G fixture transaction ran. The pod was scaled to zero and deleted after the diagnostic capture. No replacement pod was started.

This was a failed image-compatibility preflight, not G3a lifecycle evidence. At that point, the task-owned namespace, test Secret, empty Silo bucket/PVC, and cluster remained contained while the platform mismatch was corrected below.

## Corrected image platform

- Both pinned base digests are OCI multi-architecture indexes including `linux/arm64/v8`; the initial ordinary Docker build selected amd64.
- Built the same integrated main source explicitly with `docker build --platform linux/arm64`, tagged `rockstream2:g3a-e120ee9-arm64`, and labeled with exact revision `e120ee9facd6bf60fa56c66f105b7ec4ee244090`.
- The resulting image is `linux/arm64`; `docker run --platform linux/arm64 --rm rockstream2:g3a-e120ee9-arm64 --help` passed.
- No source or chart files changed. The task reused this cluster and empty Silo bucket; no second cluster was created. No W1-G transaction had run at this point in the chronology.

## Follow-up: successful G3a-entry single-owner lifecycle smoke

This appendix follows the chronological preflight failures above. It does not erase or relabel them.

- Current integrated main was `e120ee9facd6bf60fa56c66f105b7ec4ee244090` (PR #625, independently reviewed Silo-backed G3a Helm profile). The Dockerfile, lockfile, crates, and fixtures are unchanged from the source commit used for the chart. The final native image `rockstream2:g3a-e120ee9-arm64` was built for `linux/arm64` and labeled with that exact revision.
- The fresh task cluster was `rockstream-g3a-20261215-9cf21247`, k3d 5.9.0 / K3s v1.35.5+k3s1, one arm64 server capped at 2 GiB. The old exposed cluster was reported deleted by the maintainer; its name/context/kubeconfig were not inspected or accessed. The task used a separate mode-0600 kubeconfig.
- The Silo Helm profile became READY: Rockstream `512Mi`, Silo native sidecar `256Mi`, bootstrap `64Mi`; one pod, no Service. Host had 424 GiB free. The k3d node remained below its 2 GiB cap (Docker stats peak observed 1.315 GiB); MemoryPressure and DiskPressure were false. The Silo PVC remained Bound to `pvc-430cd389-1acb-4ebb-9f6f-cc14dfb5b9ad` throughout.
- The first W1-G driver invocation under the restricted shell failed before transactions because that shell could not connect to localhost; its bad-password branch received no SQLSTATE. A host-level read-only psql control returned the expected `FATAL: authentication failed`, establishing that the earlier failure was the sandbox's network denial. The corrected invocation passed the existing bad-password SQLSTATE `28P01` check, authenticated SQL, empty-state check, and exact-oracle/published-cut checks for W1-G sequences 1 and 2. It completed in 0.22 seconds without a rebuild. The progress query returned `2|2|2|2||||f|16540682|3|0|313|66643`.
- Before restart, app pod UID `67b276ab-9032-4734-adac-5779a9554983` / container ID `51d649814452034d1db73566f2ab62dddd253a68eb18e6bc9d75eb1626cde947` was scaled down. Rockstream reported `terminated/Completed`, exit code 0 at `2026-12-15T22:05:35Z`; Kubernetes recorded stopping both `rockstream` and `silo` and deleted the pod. Only after that was the StatefulSet returned to one replica. The PVC and PV identity stayed unchanged.
- New pod UID `dc9aca9d-58b9-4000-bc71-27b03b5e2490` / app container ID `35d5fb74e147055bff223f1967f0e0f5893cb6f47d70ec5af61941d8cba10933` was READY with zero restarts. Silo sidecar was ready with zero restarts; bucket-init completed with exit 0. Rockstream emitted `READY backend=silo-local address=127.0.0.1:55432` and the authenticated progress query returned `2|2|2|3||||f|16540682|3|0|313|`.
- The first recovery driver invocation stopped before authentication because its port-forward still targeted the deleted pod sandbox. Exact diagnostic: `failed to find sandbox ... in store: not found`; no recovery-phase work ran. A new port-forward to the replacement pod passed authenticated `rockstream_progress()`. The existing recovery phase then passed: it verified the durable first two tokens and exact recovered cut 2, applied the remaining W1-G transactions, and checked exact cuts 3 and 4. The read-only winner phase passed for all four durable tokens and the final published cut. Final progress was `4|4|4|3||||f|5500021|5|0|246|65399`.
- The private token file was mode 0600, four lines / 1,260 bytes, SHA-256 `ba684434f6c87411a3c632f6d17ef4f2e36a0544c373b6e121f8fc84a1ac8ec6`. Token contents and the password were not printed.

### Accepted scope and remaining G3a-entry checks

This is evidence for one task-owned, single-node k3d Silo chart deployment and sequential single-owner pod restart/recovery. Rockstream's ephemeral pod-local state was replaced; the Silo PVC containing authoritative object state was intentionally retained. This is the accepted recovery model, not an empty-object-store disaster-restore test.

The remaining G3a-entry obligations are a competing activation in the shared same-home domain, a fencing/stale-owner negative, and fail-closed behavior while predecessor termination is uncertain. The proportionate follow-up is to reuse this chart profile and existing Silo lock, with no Kubernetes lease or new coordinator:

1. While the serving Rockstream process is alive, `kubectl exec` a second copy of the same binary in the same Pod, with the same `HOME=/tmp`, Silo bucket and task credentials. Reuse the existing `expect_silo_owner_lock` behavior; require the owner-lock error before a second `READY`, then confirm the first process still serves with unchanged progress, durable tokens and exact rows. This checks only same-home competing activation.
2. Exercise the uncertain-predecessor negative in that same Pod: briefly stop, but do not kill, the predecessor; attempt a same-home contender and require the existing lock to reject it. Confirm the Pod restart count stays unchanged, then resume the predecessor. This proves same-home lock rejection only; the replacement/GC guard is a supervisor-procedure check, not an application state-machine test. While termination proof is withheld, keep replicas at one and record no replacement pod becoming READY and unchanged Silo object inventory. Do not start a replacement or run GC until process exit and PID absence are observed; resume the predecessor and use the normal confirmed-termination path afterward. Do not force-delete the Pod.
3. Reuse the already captured chart restart evidence: it advanced the reported generation `2→3` while preserving accepted tokens and exact cuts. Also reuse the G2 `owner_generation_uses_root_fence_and_rejects_stale_generation` regression, which exercises stale-generation rejection through `LocalDurableStore`, plus #609 Silo recovery evidence. No repeat of those successful cases or second fence is needed. Together they do not demonstrate a live stale writer against Silo in a different Pod, whose `/tmp` lock is separate; keep cross-Pod/cross-home fencing outside this claim.

These checks do not qualify distinct Pod homes, cross-Pod/cross-home ownership, force deletion, node partitions, multi-node failure, Azure behavior, full G3a acceptance or production readiness. The Silo PVC was retained intentionally. The earlier amd64/arm64 image mismatch, sandbox network denial and stale port-forward failure remain historical failures with their causes. No Azure, Azurite, Kubernetes provider, external proxy, or cloud expenditure was used.

## Cleanup

- Deleted only the fresh task-owned k3d cluster `rockstream-g3a-20261215-9cf21247` after evidence capture. `k3d cluster list` is empty and no matching task container remains.
- Removed the task password, four-token file, kubeconfig, and raw startup log. The sanitized qualification report is preserved in this repository at `evidence/g3a/k3d-silo-single-owner-smoke-2026-12-15.md`. Task image tags and unrelated Docker resources/caches were left untouched.

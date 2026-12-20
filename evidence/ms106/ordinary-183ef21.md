# Ordinary comparison with unresolved source provenance

The synthetic local comparison's [raw JSONL](ordinary-183ef21.jsonl) contains metadata and all 18 arms. [Stderr](ordinary-183ef21.stderr) is empty. The prior report stated that the process exited 0, but the retained JSONL and stderr do not independently establish its exit status. SHA-256 values are `d5d52787173984c94d16a4b0303ab9b37600e3b251db629606f2d92eb545d1bd` and `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`, respectively.

Ordinary release binary SHA-256 was `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`, but its exact source checkout is unresolved. The original evidence note attributed it to clean merged source `183ef21b6c4ae0c9b14582019e2576d2390a0b46`, while contemporaneous progress associated the run with `5bee66e8565719e3927050ac88342be74e286642`. The output filename below also contains `5bee`. Neither claim has been independently established. A later rebuild cannot prove the provenance of the binary used for this run.

The production crate sources, workspace manifests, lockfile, Rust toolchain and Cargo configuration are unchanged between `183ef21` and `f0a47a9`. The latter adds the standalone compaction decoder example and benchmark evidence. This source comparison does not identify the checkout used to build the measured binary or establish a reproducible build. The unresolved identity limits the run as exact-revision acceptance evidence.

The runner was `b4027aec71e4fda457336cd693c139ea7ae3356e` with benchmark script SHA-256 `b9574826674d8e7e00b6ea13c18b0c2308c855024313051fc3d58c6e6661a082` and proxy SHA-256 `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`. This runner's code is also integrated in `f0a47a9`. Python was 3.9.6, PostgreSQL 18.7, Silo digest-pinned and the machine arm64 macOS 27.2.1.

```sh
python3 -u scripts/benchmark_native_overlap.py --binary /private/tmp/rs106-merged-release/release/rockstream > /private/tmp/ms106-5bee-read-final.jsonl 2> /private/tmp/ms106-5bee-read-final.stderr
```

The fixture uses three repetitions of one, two and five results at each of zero and eight unrelated pairs. Each arm runs three 96-transaction windows at 5/s and ten snapshot batches/s, with five result reads per batch. PostgreSQL's commit timestamp is paired with the first observed correct snapshot at or beyond each cut. Clock-offset sampling detects observed changes above 10 ms, while transient steps between samples remain possible. First observed response is not earliest visibility. Event trace, snapshot reads and monitoring contribute overhead.

Proxy counts classify object paths rather than causally identifying internal tasks. Status histograms include expected 304/404 responses. Bytes are completed request and upstream response bodies, excluding headers, physical TCP and partial transfers. Any observed incomplete transfers reject an arm. Automatic per-call retry is configured off. Maintenance rescheduling needs the separately captured compaction metadata diagnostic.

The [earlier polling run](polling-cc442412.md) failed because it missed one sampled cut. A [tracing run](incomplete-statuses.jsonl) was stopped after eight arms when exact status histograms were found missing ([stderr](incomplete-statuses.stderr), exit 130). A [later tracing run](incomplete-raw-samples.jsonl) was stopped after 15 arms when raw latency samples were found missing ([stderr](incomplete-raw-samples.stderr), exit 130). Neither is a complete comparison. This artifact does not establish cloud-provider or production qualification.

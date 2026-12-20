# Admin manifest retry control

Predeclared at https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7894001918. The independently reviewed harness is commit `40c7ccb8a182b53fdf3064766aeccce2a15901dd`, tree `a94a18db525a628b2ec1c02880aa1cd851f789e5`, based on `bc8a879bad7a255638149dc03fe4d39c6b5963d3`. The tested release binary was built from the clean detached `bc8a879` tree `f82574def5e22577f55d77461723aab0501e4974`, and has SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. Its prior build and provenance are recorded in the bc8a879 post-merge smoke evidence. Fixtures use disposable local PostgreSQL with the inherited server version check for 18.7 and Silo.

Run from the harness checkout:

```sh
python3 -Bu scripts/check-native-admin-retry.py --binary /private/tmp/ms106-smoke-bc8/target/release/rockstream
```

The process exited 0. The transient case recorded the manifest GET returning 503 then 200 at the same path and verified object-only exact results and the next transaction. The persistent case recorded eleven same-object 503 responses and `Authority::open deadline` at 12.014 seconds, then drained the proxy and verified unchanged source feedback, object-only exact results and the next transaction. Both cases recorded zero outstanding proxy requests after drain. The individual ordered request records and cuts are in [the full output](admin-retry-40c7ccb.log). The pre-open request capture includes requests in flight when the worker exits and is frozen only after listener shutdown and drain. It does not establish general cancellation of all transport work or competing-writer fencing.

SHA-256 values:

- Raw log: `266a5dd266402b42f70251632c263d0e8a719620174797ba9213704bcb9279b1`.
- `scripts/check-native-admin-retry.py`: `35f999bd05788d393b1adcdec96574d6087572416ba230c6b9efc04dbd5c06dd`.
- `scripts/test_native_admin_retry.py`: `79a5d57e8efbcbe046c75faeecb89f2eef3a226d6cd350666b5b345fe2a1ad75`.
- `scripts/native_silo.py`: `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`.
- `scripts/check-native-overlap.py`: `4e7cf73a2cbb07aab2f105bbc0314bbf00b8d36bdfa697ea0c0eb9eb4ead6056`.
- `scripts/check-native.py`: `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`.

Three helper unit tests and Ruff passed before the live run. Independent review covered the exact harness and its negative controls; it did not independently rerun live services.

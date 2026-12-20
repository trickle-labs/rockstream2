# MS-106 one- and two-result local process checks

A clean detached checkout of `f0a47a9fda73331f54ad135092b0d9fcafd4c3aa`, tree `0ef5b93dd159a669829a6c4cb2b45fdcf69e6020`, supplied the tested binary. It was built with `cargo build -p rock-cli --locked --offline --features test-publication-gate`. Binary SHA-256 was `2bea2ef664f3aaa5d972df6e62da810ee7152b1a9c8e04ccc808972fe0cd7028`.

The test harness commit `f0e1a10a665c3ebb3f05e3d3959d10f126dd1150` is the reviewed mode-controls change `39ad85b` reconciled onto f0a47a9. It changes only the overlap process script and its metadata negative-control test. Run from that harness checkout:

```sh
PYTHONPYCACHEPREFIX=/private/tmp/ms106-mode-pycache python3 -m unittest discover -s scripts -p test_native_modes.py
python3 -Bu scripts/check-native-overlap.py --binary /absolute/path/to/rockstream --modes
```

Both commands passed. [Raw process output](modes-f0a47a9.log) SHA-256 is `bc9f05856efbf8d5a7d0a42ecddc91684f54cf17ca688a999067ba21a9559925`. The process script SHA-256 was `4e7cf73a2cbb07aab2f105bbc0314bbf00b8d36bdfa697ea0c0eb9eb4ead6056`. Its helpers were `native_silo.py` SHA-256 `924359132f3b7d32188709bb7aec282aa79863d6251ff49ad280452d8cf6842e`, `benchmark_native_overlap.py` SHA-256 `b9574826674d8e7e00b6ea13c18b0c2308c855024313051fc3d58c6e6661a082`, and `check-native.py` SHA-256 `2a249e2f36a75378e567a258a9e80e5247b837d353df890bdea71d49529f3103`. The focused Python negative control SHA-256 was `abf9c73ba56396f3b826d5c370064acece76dcf4fe57a99f7d3fa905d7889bae`.

The arm64 macOS run used native PostgreSQL 18.7 and digest-pinned disposable Silo. Each mode exercised interrupted remote commits, real duplicate redelivery and requested feedback, delayed and lost uploads, competing-owner refusal and drained replacement, exact independently evaluated SQL at recovered cuts, group failure and frozen result through reversal, pin expiry, cold continuation, failed-delete pressure and recovery. The unit negative control rejects identical result rows tagged with a stale cut or wrong definition or status.

These results are local development evidence. They do not qualify production, cloud-provider behavior or cross-host ownership.

# Capture-free snapshot follow-up

The [predeclared follow-up](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7891116976) at runner `774b6708` completed three independent trials and exited 0. Each used the instrumented binary with capture disabled and the same two-result fixture and 100 ms gate. No miss occurred. The earlier 193.201 ms snapshot and original instrumented-comparison failure remain unexplained.

[Stdout](snapshot-diagnosis-774b6708.stdout), [stderr](snapshot-diagnosis-774b6708.stderr) and the [lossless manifest and trial archive](snapshot-diagnosis-774b6708.tar.gz) have SHA-256 values `b2914140b9eda09bdfa43cab174715e86c7168019eb7cc9b8d14e8ddede8fd02`, `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` and `2376ef041333c075d29011547359d869ea37fd23a3738e2b6cfb66c3cbb8d97b`. The manifest records binary SHA-256 `a355f1329a29e24f0be0479cda7441cf83d774d879ef7f28a59c2f8cfddfc4d6`.

Per-command start/end times and the post-failure CPU/state sample were designed to be retained on a miss. Since no miss occurred, these diagnostic details are absent. The successful trials are not a replacement for the incomplete instrumented comparison or production qualification.

# Previously untried instrumented arms

The [predeclared partial diagnostic](https://github.com/trickle-labs/rockstream2/issues/692#issuecomment-7891241694) using wrapper `2bcff112440ef592003ba39c103ff884673f69eb` exited 0. All ten previously untried configurations completed once. The seven earlier completed arms and the original failed arm were excluded. This is partial diagnostic evidence and does not turn the failed 18-arm instrumented comparison into a pass.

[Raw stdout](instrumented-remaining-2bcff11.stdout), [stderr](instrumented-remaining-2bcff11.stderr) and the [lossless per-arm results and spool archive](instrumented-remaining-2bcff11.tar.gz) have SHA-256 `91102992cfeb7d1a13675039954107a3418ad27ae81ffd78aa3863c98401b89b`, `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`, and `c7e97b4a1216b49e8999361a9ef87dc28a5e616a7ab9e8e0924bfa5fcc31e477`. The archive manifest records the exact binary and decoder hashes, prior raw input hash, selected arm list and caller-reported decoder provenance. Use the command and conditions in the predeclared issue comment to reproduce.

The original [failed comparison](instrumented-partial.md), [schedule diagnosis](schedule-diagnosis-bdc05c6.md) and [snapshot follow-up](snapshot-diagnosis-774b6708.md) remain applicable. These synthetic local observations do not establish production qualification.

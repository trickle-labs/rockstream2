# Compaction reschedule control

This local control exercised failed Silo SST reads while a native worker was
compacting. The [raw log](control.log) and [metadata spool](spool.tar.gz)
contain synthetic fixture data. SlateDB's saved compaction states were decoded
offline with the example at commit `1de4e259ea9dcfaaf944cdd91ec9abc2bc78c6b6`.

The debug Rockstream binary SHA-256 was
`903e481f7be0b4c55baccbb6d309f13258f889432d5df43f482422dacd848e64`.
It came from an uncommitted working tree based on `cc442412` with an
additional blocked-stderr trace draft. It cannot establish final-candidate
behavior. The decoder SHA-256 was
`895d9b5eb67fc9c360033b06bd9a1a4b2d3d4e3c145232cc5e1ea2ec0a8938cb`.
The host used disposable PostgreSQL 18.7 and the pinned local Silo fixture.
The control used the original MS-105 mode. It exercised the shared SlateDB
compaction configuration but did not run the five-result mode.

The control reported 84 failed reads, 58 consecutive captured revisions,
22 Running-to-Scheduled transitions and 22 subsequent Running claims. It
captured 16,660 bytes with 17.345 ms of callback wall time and zero ambiguous
responses. A transition can follow a failed job, graceful shutdown or stale
worker reclaim. The count does not establish the cause of every transition.
Capture was enabled for this diagnostic and alters I/O timing.

The following command ran the control with the given binary paths and wrote
the retained log and spool.

```sh
python3 -Bu scripts/check-compaction-capture.py /private/tmp/rs-five-impl/target/debug/rockstream /private/tmp/rs-five-impl/target/debug/examples/compaction-transitions /private/tmp/ms106-compaction-spool-a > /private/tmp/ms106-compaction-control-a.log 2>&1
```

Extract the archive to an empty directory and pass that directory with
`58` to the decoder to replay the state transitions. A missing revision
fails the decoder. The proxy must also report zero ambiguous compaction
writes for the captured prefix to be considered complete.

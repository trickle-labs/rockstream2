# Scoped synchronous Azure copy

The SAS-only diagnostic adapter uses Put Blob From URL for a source and target
inside the same UUID-bound container and run prefix. Before a copy it creates an
exclusive, durable destination claim; a restarted writer must use the same
private claim directory. A collision, interrupted attempt or repeated destination
fails closed. It HEADs the source through the same journal, attempt budget and
one-shot transport, requires one strong ETag and one numeric block-blob length,
and charges that length against a separate checked logical-copy-byte limit.
The copy uses the observed source ETag and the requested destination mode, and
accepts only HTTP 201. Request-body byte counters remain zero for this operation:
they are not a count of bytes read or written within Azure.

A credential-free source URL is visible to the journal and metrics. The SAS
transport validates its exact host, container, run prefix, source condition and
request shape, then adds the SAS to both the destination query and source header
only at the final transport boundary. The source header is marked sensitive.
A timeout, unexpected response or failed source condition signals an
inconclusive run. Layout clone futures watch that signal and stop rather than
waiting for SlateDB's unbounded generic retries. Copies are serialized, so a
waiting copy makes no requests after a fatal result, including cancellation of
an in-flight PUT. An independent supervisor is
still needed to enforce process exit and the container cleanup deadline. A
failed rename leaves its source intact; successful rename uses the object-store
trait's existing copy-then-delete semantics, which do not protect against a
concurrent source change between copy and delete.

The fake transport tests cover SAS injection, source and target conditions,
attempt and logical-byte limits, source metadata validation, retry suppression
and source preservation. The checkpoint clone test runs real SlateDB and its
pinned Azure SDK through the configured journal, budget and scoped SAS stack.
The fake service verifies the WAL copy's source HEAD and ETag condition and
materializes the exact source bytes. The reopened clone reads the checkpoint's
value and applied-cut marker after the source advances. A `202/pending` control
stops the actual SlateDB clone future after one copy request. This test contacts
no Azure service and does not establish provider conformance or billing behavior.

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml nonempty_checkpoint_clone
```

An admitted layout worker enables this adapter only for the fixed W1-G and
nonempty checkpoint diagnostics described in [the owner launcher](SAS_WRITER.md).
The SAS handoff binds the exact claim directory inode and the logical-byte
allowance. Standalone layout modes still refuse Azure. Real Azure copy behavior
and cross-process claim reuse remain unverified.

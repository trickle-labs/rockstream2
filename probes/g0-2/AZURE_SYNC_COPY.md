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

The fake tests exercise the actual SlateDB Admin clone on an ambiguous response,
SAS injection, source and target conditions, attempts and logical-byte limits,
source metadata validation, retry suppression and source preservation. Azure has
not been contacted. Real provider acceptance, source/destination billing,
internal provider read counts, metadata behavior and complete workload
qualification remain unverified. The claim directory and process-local byte
allotment need trusted cross-process ownership and campaign-wide allocation.
Both the non-test SAS mode and Azure layout modes remain blocked until the
independent watchdog and disposable preflight are integrated and verified.

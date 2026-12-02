# Pre-G1 Arrow 60 baseline assessment

Issue [#148](https://github.com/trickle-labs/rockstream2/issues/148) tracks the
complete refresh and its exact candidate and check evidence. This note concerns
the existing disposable W1-G kernel, not a production allocation guarantee.
The historical G0.4 observations remain at their original dependency versions.

The semantic workspace pins `arrow-array`, `arrow-buffer`, and `arrow-schema`
to 60.2.0; its lockfile also resolves `arrow-data` to 60.2.0. The published
[DataFusion 56.0.0 workspace manifest](https://github.com/apache/datafusion/blob/56.0.0/Cargo.toml)
uses Arrow 60.1.0-compatible requirements, which permit 60.2.0. This is a
manifest compatibility assessment, not a complete binder dependency resolution
or a reason to add DataFusion to the pure kernel. #144 must verify the actual
integrated dependency graph and semantics.

Arrow 60's `OffsetBuffer::try_from_lengths` checks arithmetic overflow but
constructs a separate `Vec` using infallible allocation; it does not accept the
existing reserved offset buffer. The probe already reserves output vectors
fallibly, checks capacity and offset conversion, and retains their owner and
admission ticket through Arrow buffers and slices. Replacing that path with the
new constructor would lose that ownership and accounting arrangement. The
existing `OffsetBuffer::new` validates internally generated, nonempty,
monotonic offsets; it is still an assertion-based constructor. Arrow's fallible
`MutableBuffer` growth APIs do not remove the other wrapper allocations here.
Decimal output remains `Decimal128(38, 2)` and the existing checked aggregate
and frozen-cut tests remain the semantic evidence.

Arrow array memory-size reporting and the probe's logical budget do not prove
physical allocation accounting for shared backing storage, temporary and wrapper
allocations, allocator failure, or process headroom. Those existing gaps remain
for P2.5; this upgrade does not qualify a runtime resource profile.

The W1 spike tests now exercise `try_from_lengths` offset and arithmetic
overflow, and `MutableBuffer::try_reserve` length/layout errors with unchanged
content and capacity followed by a successful append. These deterministic
dependency checks do not inject an allocator failure or exercise a production
G1 Arrow boundary; retained-slice and scratch-rejection tests remain separate.

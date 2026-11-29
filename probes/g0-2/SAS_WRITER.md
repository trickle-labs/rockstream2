# User-delegation SAS writer prototype

The explicit `delegation-sas` writer uses a container-scoped Azure user-delegation
SAS. The non-test CLI rejects this mode until the disposable preflight, request
budget and independent cleanup watchdog are integrated; no Azure campaign is
authorized by this code. Existing Shared Key behavior remains the default.

The test path accepts only a canonical UUIDv4 run, a container named
`rockstream-g02-<uuid>`, and an account named `rockstreamg02` followed by the
first 11 hex digits of that UUID. The SAS comes from an absolute-path private,
owner-only regular file under a trusted parent directory. It requires container
scope (`sr=c`), HTTPS-only (`spr=https`), `rcwdl` permissions, delegation fields,
RFC 3339 start/expiry times, a currently valid delegation interval and a maximum
24-hour remaining validity. It rejects duplicates and unsupported SAS fields.
This is intentionally narrower than the full Azure SAS format.

The SDK is configured with an empty SAS credential so it builds request URLs
without the secret. The validated query is attached only beneath the journal,
worker dispatch cap and HTTP metrics. The test path requires explicit worker
attempt and request-body-byte allotments in `ROCKSTREAM_G02_WORKER_MAX_ATTEMPTS`
and `ROCKSTREAM_G02_WORKER_MAX_BODY_BYTES`. It also requires
`ROCKSTREAM_G02_WORKER_MAX_RESPONSE_BYTES_PER_ATTEMPT`, a maximum number of
response body bytes delivered to the SDK for each admitted request. A stream
that exceeds the limit fails even without a Content-Length header and blocks
later admissions. Requests already admitted remain charged. The frozen
campaign can sum attempts times response allowance across workers before launch.
Transport buffering, HTTP framing, headers, and provider-side operations are
outside this body limit and need their own cost evidence. The trusted launcher
must reserve each allotment durably before launch and refrain from reissuing it
on a restart. SAS-mode mutations are all
recorded as ambiguous. Provider error
bodies are discarded and SAS-backed object-store errors, including streaming and
multipart errors, are sanitized while preserving common error categories. The
transport rejects other hosts and containers. Fake SDK tests verify request
attachment, error and journal redaction, scope and file handling; they do not
prove Azure acceptance, provider cleanup, all external logging configuration, or
cloud readiness. No SAS or signing key is printed in test output.

```sh
cargo test --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin g0-2-slate-probe sas_
```

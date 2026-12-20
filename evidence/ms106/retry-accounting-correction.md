# Retry accounting correction

The earlier benchmark metadata said object-store retries were configured to zero at client and SlateDB layers. That statement is too broad. The native Silo client uses one attempt and the configured SlateDB worker paths set `object_store_max_retries` to zero, but recovery also reads the manifest through SlateDB's `Admin`, which uses its own default retry policy under Rockstream's outer 12-second startup deadline. Do not infer zero recovery retries from the earlier header.

The retained HTTP operation/status counts measure observed attempts, not whether each represents an internal retry or another logical operation. The earlier negative controls observed selected 503 behavior only. Instrumented compaction metadata captures specific whole-arm state transitions, not every retry or rescheduled operation. The original measurements and failures remain unchanged; the raw data cannot distinguish all retry causes.

The subsequent [Admin manifest retry control](admin-retry-40c7ccb.md) observed a 503 followed by a successful same-path GET, and, under persistent failures, eleven 503 responses followed by the outer `Authority::open` deadline. These observations do not provide a general retry count for the comparison workloads.

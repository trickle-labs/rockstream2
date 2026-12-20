# Publication observer integration control

Synthetic local fixture. Candidate 349299f3 release SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e`. The corrected datagram collector ran one five-result arm with three 96-transaction windows, then cold recovery and a distinguishing next update. It exited 0 and emitted [one JSON record](trace-reader-fixed.json) and [empty stderr](trace-reader-fixed.stderr).

All 288 source cut events and the cold-update event matched the expected cut sets. Snapshot reads happened to observe all 96 cuts in each window. Settled objects were 8, 11 and 9. A separate local build/test overlapped initial setup, so the recorded durations are not valid comparative timing evidence.

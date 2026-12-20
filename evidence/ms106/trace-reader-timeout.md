# Publication observer timeout counterexample

On the synthetic local fixture, candidate 349299f3 release SHA-256 `07fe52390554c34b40b83b21171fc2675990e7d4e2cfa773c30a0b3d3084b84e` and the initial datagram collector, a five-result one-arm run failed. [Captured stderr](trace-reader-timeout.stderr) shows the reader thread terminated on `socket.timeout`, followed by a broken pipe. The output JSON was empty.

The collector used `except TimeoutError`, which did not catch the local Python 3.9 `socket.timeout`. This is a harness failure. The corrected collector catches `socket.timeout`, with a real AF_UNIX datagram socketpair regression that first waits through a timeout and then receives a cut. This run is not benchmark evidence.

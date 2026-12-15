# Isolated chart preflight probe

This component is a TCP-only negative isolation check for an explicitly
prepared, task-owned local Kubernetes namespace. It sends no HTTP bytes and
does nothing without `PROBE_ISOLATED=1`, a host and its independently verified
IPv4 address. It does not start a cluster, create a storage container, count
requests, restrict deletion, or authorize a qualification attempt. It does not
explain the retained R10 failure in #507.

Run the offline controls with `node probes/g2-local/test-isolation-probe.js`.
They mock DNS, sockets, timers and the monotonic clock; they are not evidence of
Kubernetes policy enforcement or actual networking.

For a separately authorized and independently reviewed local method, the
consumer is `isolation-probe-pod.yaml`. The method must verify the namespace
name was absent before creating its task-owned namespace. Before the commands
below, verify the pod and ConfigMap names are absent in that namespace. Bind the
script and target values into a fresh task-owned ConfigMap, for example:

```sh
set -eu
kubectl --kubeconfig "$TASK_KUBECONFIG" -n "$TASK_NAMESPACE" create configmap g2-isolation-probe \
  --from-file=isolation-probe.js=probes/g2-local/isolation-probe.js \
  --from-literal=isolated=1 --from-literal=host="$TASK_HOST" \
  --from-literal=expected-ipv4="$TASK_EXPECTED_IPV4"
kubectl --kubeconfig "$TASK_KUBECONFIG" -n "$TASK_NAMESPACE" create -f probes/g2-local/isolation-probe-pod.yaml
```

The method must read the exact task-owned Azurite Service and Pod IPs from the
Kubernetes API, verify their identity, and test each target separately. Require
successful TCP-only connectivity from the proxy to each same IP before the
corresponding negative test. The negative pod must exit 0 and print only
`CONNECT_TIMEOUT`; a connection, refusal, DNS mismatch, watchdog or other
error is a failure. Record each pod's identity and result, delete only the
task-owned pod and ConfigMap after each check, and never replace a pre-existing
resource. A timeout does not prove the cause was NetworkPolicy or rule out all
other routes.

This preflight must be combined with the separately reviewed request budget,
deletion restrictions, endpoint isolation and cleanup method before running
the [chart driver](../../crates/rock-cli/tests/G2_CHART_DRIVER.md). It is not a
replacement for those controls and does not qualify P2.7 or G2.

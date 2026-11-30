# Provision the disposable trial account

`azure_trial_account.py` is a bounded second stage for the private receipts
created by `azure_trial_bootstrap.py`. It refreshes the empty-group finalizer
and exact cleanup-role checks, verifies the estimated budget and account name,
records a one-use intent, and requests a Hot ZRS account with public Blob and
Shared Key access disabled. It requires the provider's asynchronous 202 and
reads back the exact account identity, tags, creation time and security profile.

```sh
python3 probes/g0-2/azure_trial_account.py PRIVATE_BOOTSTRAP_RECEIPTS SUBSCRIPTION_ID
```

The account remains empty: this stage creates no containers, leases, credentials
or test data. The independent group finalizer remains responsible for cleanup.
The provider's create API can also update an existing account; this stage uses
the exclusive fresh group, globally available UUID-derived name, conditional
request and one-use intent, but does not claim documented atomic create-only
semantics. If it stops, preserve the receipts and inspect the exact account;
do not rerun the stage blindly. Actual cleanup, cost and the full Azure trial
remain unverified. The separate Blob and sibling cleanup setup must be armed
before writing trial data.

If the creation request was accepted but its readback stopped, use the
read-only recovery below instead of making another creation request. It checks
the saved one-use attempt and 202 receipts, refreshes the exact cleanup role and
finalizer, and verifies the owned account and complete empty container inventory
before writing `account-observed.json` once. An unverified or already recorded
result stays inconclusive. The receipt is not writer authorization; exclusive
control, cleanup readiness and the remaining trial checks still apply.

```sh
python3 probes/g0-2/azure_trial_account_observe.py PRIVATE_BOOTSTRAP_RECEIPTS SUBSCRIPTION_ID
```

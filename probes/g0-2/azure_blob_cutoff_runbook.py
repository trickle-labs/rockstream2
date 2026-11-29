"""Render a standalone Azure Automation runbook from a private G0.2 receipt."""

import argparse
import datetime as dt
import hashlib
from inspect import getsource
import json
import sys
from textwrap import indent
from urllib.request import ProxyHandler, build_opener

from azure_empty_group_watchdog import NoRedirect, Refused, managed_identity, need
from azure_preflight import Inconclusive, timestamp
from disposable_watchdog import CUTOFF_SECONDS, REQUEST_TIMEOUT_SECONDS, verify_cutoff
from watchdog_schedule import MARGIN_SECONDS, read_registration

automationassets = None  # The generated runbook imports this provider module.


def encrypted_lease(name):
    need(automationassets is not None, "lease_asset_unavailable")
    try:
        return automationassets.get_automation_variable(name)
    except Exception:
        raise Refused("lease_asset_unavailable") from None


def storage_token():
    return managed_identity(build_opener(ProxyHandler({}), NoRedirect()), "https://storage.azure.com/")


def run_cutoff(frozen, now, get_lease, get_token, cutoff):
    starts = timestamp(frozen["starts"])
    expires = timestamp(frozen["expires"])
    minimum = dt.timedelta(seconds=CUTOFF_SECONDS + 2 * REQUEST_TIMEOUT_SECONDS)
    need(starts <= now() <= expires - minimum, "outside_cutoff_window")
    lease = get_lease(frozen["lease_asset"])
    need(isinstance(lease, str) and len(lease) == 36
         and hashlib.sha256(lease.encode()).hexdigest() == frozen["lease_sha256"],
         "lease_asset_mismatch")
    token = get_token()
    need(starts <= now() <= expires - minimum, "outside_cutoff_window")
    report = cutoff(frozen["config"], lease, token)
    if not starts <= now() < expires:
        return {**report, "result": "inconclusive", "reason": "cutoff_evidence_outside_window"}
    return report


def cloud_main(frozen):
    try:
        report = run_cutoff(frozen, lambda: dt.datetime.now(dt.timezone.utc),
                            encrypted_lease, storage_token, verify_cutoff)
    except Refused as error:
        report = {"result": "inconclusive", "reason": str(error)}
    except Exception:
        report = {"result": "inconclusive", "reason": "cutoff_runtime_failure"}
    print(json.dumps(report, sort_keys=True))
    return 0 if report["result"] == "container_cutoff_observed" else 2


def render(registration, expires):
    import azure_empty_group_watchdog as automation
    import azure_preflight as preflight
    import disposable_watchdog as blob

    starts = timestamp(registration["deadline"])
    end = timestamp(expires)
    minimum = dt.timedelta(seconds=CUTOFF_SECONDS + 2 * REQUEST_TIMEOUT_SECONDS)
    need(starts + minimum <= end <= timestamp(registration["created_at"]) + dt.timedelta(
        hours=24, seconds=-MARGIN_SECONDS), "invalid_cutoff_window")
    config = registration["config"]
    frozen = {
        "config": config,
        "starts": registration["deadline"],
        "expires": expires,
        "lease_asset": f"rockstream-g02-lease-{config['run_id']}",
        "lease_sha256": hashlib.sha256(registration["lease_id"].encode()).hexdigest(),
    }
    # Bundle only the canonical transport and validators used by the worker.
    # The inner scope keeps the Blob exchange separate from Automation HTTP.
    sources = (
        "import datetime as dt, email.utils, hashlib, http.client, json, os, re, sys, time, uuid",
        "from urllib.error import HTTPError",
        "from urllib.parse import urlencode, urlsplit, urlunsplit",
        "from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener",
        "try:\n    import automationassets\nexcept Exception:\n    automationassets = None",
        f"FROZEN = {frozen!r}",
        *(f"{name} = {getattr(module, name)!r}" for module, name in (
            (automation, "ARM"), (automation, "MAX_BODY"), (preflight, "SETTINGS"),
            (blob, "CUTOFF_SECONDS"), (blob, "REQUEST_TIMEOUT_SECONDS"), (blob, "AZURE_VERSION"),
        )),
        *(getsource(item) for item in (
            preflight.Inconclusive, preflight.require, preflight.field, preflight.timestamp,
            preflight.validate_config, automation.Refused, automation.need, automation.unique_object,
            automation.NoRedirect, automation.exchange, automation.managed_identity,
        )),
        "def blob_worker():\n" + indent(getsource(blob.exchange) + "\n" + getsource(blob.verify_cutoff)
                                        + "\nreturn verify_cutoff\n", "    "),
        "verify_cutoff = blob_worker()",
        *(getsource(item) for item in (encrypted_lease, storage_token, run_cutoff, cloud_main)),
        'if __name__ == "__main__":\n    sys.exit(cloud_main(FROZEN))',
    )
    source = "\n\n".join(sources) + "\n"
    compile(source, "<blob-cutoff-runbook>", "exec")
    return source


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", help="private watchdog registration directory")
    parser.add_argument("run_id")
    parser.add_argument("expires", help="last acceptable UTC time for cutoff evidence")
    args = parser.parse_args()
    try:
        source = render(read_registration(args.directory, args.run_id), args.expires)
    except (Inconclusive, Refused, OSError):
        print("Blob cutoff render refused", file=sys.stderr)
        return 2
    print(source, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())

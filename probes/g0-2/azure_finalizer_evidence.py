"""Read the completed finalizer and observe the exact disposable ARM resources."""

import argparse
import datetime as dt
import http.client
import json
import os
import re
import ssl
import subprocess
import sys
import uuid

from azure_cutoff_witness import completed_job, json_payload, uuid_text
from azure_empty_group_watchdog import MAX_BODY, Refused
from azure_preflight import (
    ARM_API_VERSION, RESOURCE_GROUP_API_VERSION, Inconclusive, field, load_json, read_cli_json,
    require, timestamp, validate_config,
)
from azure_schedule_readback import FINALIZER_FIELDS, MARGIN, provider_minute, render_finalizer, stamp
from disposable_watchdog import REQUEST_TIMEOUT_SECONDS
from watchdog_schedule import pinned_directory
from worker_allotments import _create, _encoded

ARM_HOST = "management.azure.com"
ABSENCE_CODES = {"ResourceGroupNotFound", "ResourceNotFound", "StorageAccountNotFound"}
READ_TIME = dt.timedelta(seconds=REQUEST_TIMEOUT_SECONDS)
TOKEN_TIME = dt.timedelta(seconds=15)


def arm_token(subscription):
    try:
        info = read_cli_json(["az", "account", "get-access-token", "--subscription", subscription,
                              "--resource", f"https://{ARM_HOST}/", "--only-show-errors", "--output", "json"])
    except (OSError, subprocess.SubprocessError):
        raise Inconclusive("owner ARM token unavailable") from None
    token = field(info, "accessToken")
    require(uuid_text(field(info, "subscription")) == subscription.lower()
            and field(info, "tokenType") == "Bearer" and isinstance(token, str)
            and re.fullmatch(r"[A-Za-z0-9._~-]{1,16384}", token), "invalid owner ARM token")
    return token


def arm_lookup(resource_id, api, token):
    """Read one pinned ARM address and preserve only typed absence and request IDs."""
    client_id = str(uuid.uuid4())
    observation = {"status": None, "absence_code": None, "request_id": None, "client_request_id": client_id}
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_default_certs()
    connection = http.client.HTTPSConnection(ARM_HOST, port=443, timeout=REQUEST_TIMEOUT_SECONDS, context=tls)
    try:
        connection.request("GET", f"{resource_id}?api-version={api}",
                           headers={"Authorization": f"Bearer {token}", "x-ms-client-request-id": client_id})
        response = connection.getresponse()
        observation["status"] = response.status
        observation["request_id"] = uuid_text(response.getheader("x-ms-request-id")) or uuid_text(
            response.getheader("x-ms-correlation-request-id"))
        if response.status == 404:
            body = response.read(MAX_BODY + 1)
            require(len(body) <= MAX_BODY, "oversized ARM error")
            code = field(json_payload(body), "error", "code")
            if isinstance(code, str) and code in ABSENCE_CODES:
                observation["absence_code"] = code
    except (Inconclusive, OSError, http.client.HTTPException, ValueError):
        pass
    finally:
        connection.close()
    return observation


def observe(config, finalizer, job_name, now):
    ids = validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container", "finalizer requires a disposable scope")
    require(isinstance(finalizer, dict) and set(finalizer) == FINALIZER_FIELDS, "invalid finalizer plan")
    created, account_not_before, expires = (timestamp(finalizer[key]) for key in (
        "group_created", "account_not_before", "expires",
    ))
    starts = provider_minute(finalizer["starts"])
    deadline = created + dt.timedelta(hours=24)
    require(created <= account_not_before < starts < expires <= deadline - MARGIN and now() < deadline,
            "invalid finalizer verification window")
    source = render_finalizer(config, finalizer)
    job, output = completed_job(config["subscription_id"], finalizer, job_name, starts, expires, source, now)
    require(isinstance(output, dict) and set(output) in (
        {"result", "status"}, {"result", "status", "request_id"},
    ) and output["result"] == "delete_accepted" and type(output["status"]) is int and output["status"] in (200, 202)
            and ("request_id" not in output or uuid_text(output["request_id"])),
            "finalizer job did not record accepted deletion")

    group = ids["account"].split("/providers/", 1)[0]
    result = {
        "result": "inconclusive", "evidence_scope": "arm_absence_only",
        "run_id": config["run_id"], "group_id": group, "account_id": ids["account"],
        "finalizer_job": {**job, "delete_status": output["status"], "delete_request_id": output.get("request_id")},
    }
    require(now() + TOKEN_TIME + 2 * READ_TIME < deadline, "finalizer verification window too short")
    token = arm_token(config["subscription_id"])
    require(now() + 2 * READ_TIME < deadline, "finalizer verification window expired before group lookup")
    result["group_lookup"] = arm_lookup(group, RESOURCE_GROUP_API_VERSION, token)
    if (result["group_lookup"]["absence_code"] == "ResourceGroupNotFound" and now() + READ_TIME < deadline):
        result["account_lookup"] = arm_lookup(ids["account"], ARM_API_VERSION, token)
        if result["account_lookup"]["absence_code"] in ABSENCE_CODES and now() < deadline:
            result["result"] = "finalizer_absence_observed"
    result["observed_at"] = stamp(now())
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="frozen disposable storage configuration")
    parser.add_argument("finalizer_plan", help="entry for the same finalizer that was armed")
    parser.add_argument("job_name", help="exact completed scheduled finalizer job resource name")
    parser.add_argument("output", help="new evidence file in an absolute, private directory")
    args = parser.parse_args()
    directory = None
    try:
        parent, filename = os.path.split(args.output)
        require(filename not in ("", ".", "..") and not os.path.lexists(args.output),
                "invalid or occupied evidence path")
        directory = pinned_directory(parent)
        config = load_json(args.config)
        try:
            result = observe(config, load_json(args.finalizer_plan), args.job_name,
                             lambda: dt.datetime.now(dt.timezone.utc))
        except (Inconclusive, Refused, OSError, ValueError, OverflowError):
            result = {"result": "inconclusive"}
        _create(directory, filename, _encoded(result))
    except (Inconclusive, Refused, OSError, ValueError, OverflowError):
        result = {"result": "inconclusive"}
    finally:
        if directory is not None:
            os.close(directory)
    print(json.dumps({"result": result["result"]}, sort_keys=True))
    return 0 if result["result"] == "finalizer_absence_observed" else 2


if __name__ == "__main__":
    sys.exit(main())

"""Read-only owner observation of the fixed sibling around the cutoff witness."""

import argparse
import datetime as dt
import hashlib
import email.utils
import http.client
import ssl
import uuid
import json
import os
import re
import subprocess
import sys

from azure_cutoff_witness import (MAX_PRIVATE_BYTES, json_payload, private_bytes, uuid_text,
                                  validate_scheduled_job_name)
from azure_empty_group_watchdog import Refused
from azure_preflight import (Inconclusive, field, read_cli_bytes, require,
                             timestamp, validate_config, load_json)
from azure_schedule_readback import stamp
from watchdog_schedule import pinned_directory, read_registration
from worker_allotments import _create, _encoded

# Bounded token acquisition and one HTTPS request, plus receipt persistence.
WINDOW = dt.timedelta(seconds=35)


def observe(config, sibling):
    """One owner-Entra authenticated HEAD on the exact primary container."""
    token = read_cli_bytes(["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
                            "--subscription", config["subscription_id"], "--query", "accessToken",
                            "--output", "tsv", "--only-show-errors"]).strip()
    require(1 <= len(token) <= 16384 and re.fullmatch(rb"[A-Za-z0-9._~-]+", token), "invalid owner token")
    client_id = str(uuid.uuid4())
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    connection = http.client.HTTPSConnection(f"{config['account']}.blob.core.windows.net", port=443,
                                              timeout=15, context=context)
    try:
        connection.request("HEAD", f"/{sibling}?restype=container", headers={
            "Authorization": "Bearer " + token.decode("ascii"), "x-ms-version": "2023-11-03",
            "x-ms-date": email.utils.formatdate(usegmt=True), "x-ms-client-request-id": client_id,
        })
        response = connection.getresponse()
        def one(name):
            values = [value for key, value in response.getheaders() if key.casefold() == name]
            return values[0] if len(values) == 1 else None
        etag = one("etag")
        request_id = uuid_text(one("x-ms-request-id"))
        require(response.status == 200 and request_id is not None and isinstance(etag, str)
                and re.fullmatch(r'"[!#-~]{1,510}"', etag), "sibling HEAD inconclusive")
        return {"etag_sha256": hashlib.sha256(etag.encode("ascii")).hexdigest(),
                "request_id": request_id, "client_request_id": client_id, "status": 200}
    finally:
        connection.close()


def run(phase, registration_dir, run_id, plan, now):
    registration = read_registration(registration_dir, run_id)
    config = registration["config"]
    validate_config(config)
    require(config["run_id"] == run_id and config["cleanup"]["scope"] == "disposable-container",
            "invalid disposable registration")
    require(phase in ("before", "after"), "invalid phase")
    sibling = "rockstream-g02-control-" + run_id.replace("-", "")[:8]
    binding = {name: hashlib.sha256(_encoded(value)).hexdigest() for name, value in
               (("registration_sha256", registration), ("plan_sha256", plan))}
    directory = pinned_directory(registration_dir)
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (registration["directory_device"], registration["directory_inode"]),
                "registration directory changed")
        deadline = timestamp(registration["deadline"] if phase == "before" else field(plan, "finalizer", "starts"))
        require(now() + WINDOW < deadline, "observation window elapsed")
        prefix = f"{run_id}.sibling-{phase}"
        if phase == "before":
            require(not os.path.lexists(os.path.join(registration_dir, f"{run_id}.cutoff-before.intent")),
                    "cutoff witness already started")
            job = None
        else:
            prior = json_payload(private_bytes(directory, f"{run_id}.sibling-before.json", MAX_PRIVATE_BYTES))
            target_bytes = {
                phase: private_bytes(directory, f"{run_id}.{phase}.json", MAX_PRIVATE_BYTES)
                for phase in ("cutoff-before", "cutoff-after")
            }
            first, final = (json_payload(target_bytes[phase]) for phase in ("cutoff-before", "cutoff-after"))
            require(_encoded(first) == target_bytes["cutoff-before"]
                    and _encoded(final) == target_bytes["cutoff-after"], "noncanonical target witness receipt")
            intent_before = json_payload(private_bytes(directory, f"{run_id}.cutoff-before.intent", MAX_PRIVATE_BYTES))
            intent_after = json_payload(private_bytes(directory, f"{run_id}.cutoff-after.intent", MAX_PRIVATE_BYTES))
            require(all(isinstance(value, dict) for value in (prior, first, final, intent_before, intent_after)),
                    "malformed witness receipt")
            require(all(intent.get(k) == v for intent in (intent_before, intent_after) for k, v in binding.items())
                    and intent_before == intent_after and prior.get("binding") == binding
                    and prior.get("result") == "sibling_before_observed" and prior.get("run_id") == run_id
                    and prior.get("sibling") == sibling and prior.get("primary_endpoint") == config["primary_blob_endpoint"]
                    and field(first, "result") == "before_witness_observed" and field(final, "result") == "cutoff_witness_observed"
                    and first.get("run_id") == final.get("run_id") == run_id
                    and first.get("primary_endpoint") == final.get("primary_endpoint") == config["primary_blob_endpoint"]
                    and timestamp(field(prior, "observed_at")) < timestamp(field(first, "observed_at"))
                    < timestamp(field(final, "observed_at")) <= now(), "witness linkage or ordering mismatch")
            job = field(final, "cutoff_job")
            name = field(job, "job_name")
            scheduled = timestamp(registration["deadline"])
            validate_scheduled_job_name(name, field(plan, "blob", "link_id"), scheduled)
            require(all(uuid_text(field(job, key)) for key in
                            ("job_id", "delete_request_id", "delete_client_request_id", "verification_request_id"))
                    and scheduled <= timestamp(field(job, "start")) < timestamp(field(job, "end"))
                    <= timestamp(field(final, "observed_at")) <= now(), "cutoff job linkage mismatch")
        _create(directory, prefix + ".intent", _encoded(binding))
        require(now() + WINDOW < deadline, "observation window elapsed")
        observation = observe(config, sibling)
        require(now() < deadline, "observation finished too late")
        if phase == "before":
            require(not os.path.lexists(os.path.join(registration_dir, f"{run_id}.cutoff-before.intent")),
                    "cutoff witness overlapped sibling observation")
        else:
            require(observation["etag_sha256"] == field(prior, "observation", "etag_sha256"), "sibling container version changed")
        report = {"result": f"sibling_{phase}_observed", "run_id": run_id, "sibling": sibling,
                  "primary_endpoint": config["primary_blob_endpoint"], "binding": binding,
                  "observation": observation, "observed_at": stamp(now())}
        if job is not None:
            report["cutoff_job"] = job
            report["target_witness_sha256"] = {
                phase: hashlib.sha256(raw).hexdigest() for phase, raw in target_bytes.items()
            }
        _create(directory, prefix + ".json", _encoded(report))
        return report
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("before", "after"))
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    parser.add_argument("owner_plan")
    args = parser.parse_args()
    try:
        report = run(args.phase, args.registration_directory, args.run_id, load_json(args.owner_plan),
                     lambda: dt.datetime.now(dt.timezone.utc))
        result = report["result"]
    except (Inconclusive, Refused, OSError, ValueError, OverflowError, subprocess.SubprocessError, http.client.HTTPException):
        result = "inconclusive"
    print(json.dumps({"result": result}))
    return 0 if result.startswith("sibling_") else 2


if __name__ == "__main__":
    sys.exit(main())

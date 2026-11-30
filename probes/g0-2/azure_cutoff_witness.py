"""Observe one disposable cutoff as the same scoped writer before and after cleanup."""

import argparse
import datetime as dt
import email.utils
import hashlib
import http.client
import io
import json
import os
import re
import ssl
import stat
import sys
import tempfile
import uuid
from urllib.parse import parse_qsl

from azure_blob_cutoff_runbook import render
from azure_empty_group_watchdog import Refused
from azure_preflight import (
    Inconclusive, capture, check, field, load_json, provider_timestamp, read_json, require, timestamp, validate_config,
)
from azure_schedule_readback import fetch, job_scope, readback, stamp, verify_id
from disposable_watchdog import AZURE_VERSION, CUTOFF_SECONDS, REQUEST_TIMEOUT_SECONDS
from watchdog_schedule import pinned_directory, read_registration, valid_lease
from worker_allotments import _create, _encoded

BODY = b"rockstream-g02-cutoff\n"
BEFORE_KEY = "cutoff-witness-before"
LATE_KEY = "cutoff-witness-late"
REQUEST_TIME = dt.timedelta(seconds=REQUEST_TIMEOUT_SECONDS)
PHASE_TIME = 2 * REQUEST_TIME
TOKEN_FIELDS = {"sp", "st", "se", "spr", "sv", "sr", "sig", "skoid", "sktid", "skt", "ske", "sks", "skv"}
MAX_PRIVATE_BYTES = 65536
AUTHORIZATION_ERRORS = frozenset({
    "AuthenticationFailed", "AuthorizationFailure", "AuthorizationPermissionMismatch",
    "AuthorizationServiceMismatch", "KeyBasedAuthenticationNotPermitted",
    "QueryParameterSasMandatory", "UnauthorizedBlobOverwrite",
})


def uuid_text(value):
    if isinstance(value, str):
        try:
            parsed = str(uuid.UUID(value))
        except ValueError:
            return None
        return parsed if parsed == value.lower() else None
    return None


def private_bytes(directory, name, limit):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    with os.fdopen(os.open(name, flags, dir_fd=directory), "rb") as source:
        before = os.fstat(source.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_uid == os.geteuid()
                and before.st_nlink == 1 and before.st_mode & 0o077 == 0 and before.st_size <= limit,
                "invalid private witness file")
        payload = source.read(limit + 1)
        after = os.stat(name, dir_fd=directory, follow_symlinks=False)
        require(len(payload) == before.st_size and
                (before.st_dev, before.st_ino, before.st_ctime_ns, before.st_nlink) ==
                (after.st_dev, after.st_ino, after.st_ctime_ns, after.st_nlink),
                "private witness file changed")
        return payload


def parse_sas(raw, now, finalizer_start, lifetime_end):
    require(0 < len(raw) <= 4096 and all(0x21 <= value <= 0x7e for value in raw)
            and not any(value in raw for value in (b"#", b"?"))
            and not re.search(rb"%(?![0-9a-fA-F]{2})", raw), "invalid witness SAS")
    try:
        fields = parse_qsl(raw.decode("ascii"), strict_parsing=True, keep_blank_values=True,
                           encoding="ascii", errors="strict", max_num_fields=len(TOKEN_FIELDS))
        values = dict(fields)
    except (UnicodeError, ValueError):
        raise Inconclusive("invalid witness SAS") from None
    require(len(fields) == len(values) and set(values) == TOKEN_FIELDS
            and values["sp"] == "rcwdl" and values["spr"] == "https"
            and values["sr"] == "c" and values["sks"] == "b"
            and re.fullmatch(r"[A-Za-z0-9+/]{43}=", values["sig"])
            and all(uuid_text(values[key]) for key in ("skoid", "sktid"))
            and all(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", values[key]) for key in ("sv", "skv")),
            "invalid witness SAS scope")
    start, end, key_start, key_end = (provider_timestamp(values[key]) for key in ("st", "se", "skt", "ske"))
    require(key_start <= start <= now < finalizer_start <= end <= min(key_end, lifetime_end)
            and key_end - key_start <= dt.timedelta(days=7), "witness SAS does not span the cutoff window")


def load_sas(path, now, finalizer_start, lifetime_end):
    directory, name = os.path.split(path)
    require(os.path.isabs(directory) and name not in ("", ".", ".."), "invalid witness SAS path")
    parent = pinned_directory(directory)
    try:
        raw = private_bytes(parent, name, 4097).removesuffix(b"\n")
    finally:
        os.close(parent)
    parse_sas(raw, now, finalizer_start, lifetime_end)
    return raw


def blob_request(config, sas, method, key, etag=None):
    """One fixed request to the pinned primary. Keep elided provider headers in memory only."""
    client_id = str(uuid.uuid4())
    observation = {"status": None, "container_not_found": False,
                   "client_request_id": client_id, "request_id": None}
    mount = config["container"]
    path = f"/{mount}/{mount}/{key}?{sas.decode('ascii')}"
    headers = {"x-ms-version": AZURE_VERSION, "x-ms-date": email.utils.formatdate(usegmt=True),
               "x-ms-client-request-id": client_id}
    body = None
    if method == "PUT":
        body = BODY
        headers.update({"x-ms-blob-type": "BlockBlob", "If-None-Match": "*", "Content-Length": str(len(BODY))})
    if etag is not None:
        headers["If-Match"] = etag
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_default_certs()
    connection = http.client.HTTPSConnection(f"{config['account']}.blob.core.windows.net",
                                              port=443, timeout=REQUEST_TIMEOUT_SECONDS, context=tls)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()

        def one_header(name):
            values = [value for key, value in response.getheaders() if key.casefold() == name]
            return values[0] if len(values) == 1 else None

        status = response.status
        error_code = one_header("x-ms-error-code")
        observation.update(status=status, request_id=uuid_text(one_header("x-ms-request-id")),
                           container_not_found=status == 404 and error_code == "ContainerNotFound")
        if status == 403 and error_code in AUTHORIZATION_ERRORS:
            observation["error_code"] = error_code
        observed_etag = one_header("etag") or ""
        strong_etag = observed_etag if re.fullmatch(r'"[!#-~]{1,510}"', observed_etag) else None
        return observation, strong_etag, one_header("content-length")
    except (OSError, http.client.HTTPException, ValueError):
        return observation, None, None
    finally:
        connection.close()


def json_payload(raw):
    return read_json(io.BytesIO(raw))


def validate_scheduled_job_name(job_name, link_id, scheduled):
    """Bind the observed resource name to the exact link and planned UTC minute."""
    elapsed = scheduled - dt.datetime.min.replace(tzinfo=dt.timezone.utc)
    ticks = (elapsed.days * 86400 + elapsed.seconds) * 10_000_000 + elapsed.microseconds * 10
    parts = job_name.split("_") if isinstance(job_name, str) and len(job_name) <= 100 else []
    require(valid_lease(link_id) and len(parts) == 4 and parts[0] == "SCH" and parts[1] == link_id
            and uuid_text(parts[2]) == parts[2] and parts[3] == str(ticks),
            "cutoff Automation job does not name the armed schedule link and minute")
    return job_name


def completed_job(subscription, job, job_name, scheduled, expires, source, now, minimum_seconds=0):
    """Read the named scheduled job and match the exact source that executed."""
    _, _, account = job_scope(job, subscription)
    validate_scheduled_job_name(job_name, job["link_id"], scheduled)
    path = f"{account}/jobs/{job_name}"
    resource = fetch(subscription, path)
    verify_id(resource, path)
    info = field(resource, "properties")
    start, end = (provider_timestamp(field(info, key)) for key in ("startTime", "endTime"))
    job_id = uuid_text(field(info, "jobId"))
    # Flooring to microseconds can hide a sub-microsecond shortage in the interval.
    require(job_id is not None and field(info, "status") == "Completed"
            and field(info, "runbook", "name") == job["runbook"] and info.get("runOn") in (None, "")
            and info.get("parameters") in (None, {}) and info.get("exception") in (None, "")
            and scheduled <= start
            and start + dt.timedelta(seconds=minimum_seconds) < end < min(expires, now()),
            "cutoff Automation job did not complete in its window")
    actual = fetch(subscription, path + "/runbookContent", raw=True)
    expected = (source, source[:-1]) if source.endswith(b"\n") else (source,)
    trimmed = actual.lstrip()
    if actual not in expected and trimmed.startswith(b'"') and not trimmed.startswith(b'"""'):
        content = json_payload(actual)
        require(isinstance(content, str), "invalid cutoff job source")
        actual = content.encode("utf-8")
    require(hashlib.sha256(source).hexdigest() == job["source_sha256"] and actual in expected,
            "cutoff job source differs")
    output = json_payload(fetch(subscription, path + "/output", raw=True))
    if isinstance(output, str):
        output = json_payload(output.encode("utf-8"))
    return {"job_name": job_name, "job_id": job_id, "start": stamp(start), "end": stamp(end)}, output


def job_evidence(registration, plan, job_name, now):
    job = plan["blob"]
    source = render(registration, job["expires"]).encode("utf-8")
    evidence, output = completed_job(
        registration["config"]["subscription_id"], job, job_name, timestamp(registration["deadline"]),
        timestamp(job["expires"]), source, now, minimum_seconds=CUTOFF_SECONDS,
    )
    required = {"result", "delete_status", "delete_request_id", "delete_client_request_id",
                "verification_status", "verification_request_id"}
    require(isinstance(output, dict) and set(output) == required
            and output["result"] == "container_cutoff_observed" and output["delete_status"] == 202
            and output["verification_status"] == 404
            and all(uuid_text(output[key]) for key in ("delete_request_id", "delete_client_request_id",
                                                       "verification_request_id")),
            "cutoff Automation job did not observe typed deletion")
    return {**evidence, "delete_request_id": uuid_text(output["delete_request_id"]),
            "delete_client_request_id": uuid_text(output["delete_client_request_id"]),
            "verification_request_id": uuid_text(output["verification_request_id"])}


def capture_storage_registration(registration_dir, registration, now):
    config = registration["config"]
    with tempfile.TemporaryDirectory(prefix=".g02-cutoff-", dir=registration_dir) as scratch:
        snapshots = capture(config, os.path.join(scratch, "snapshot.json"))
        check(config, snapshots, now(), trial_only=True) if registration["version"] == 2 else check(config, snapshots, now())
    container = field(snapshots, "container", "resource", "properties")
    require(field(container, "leaseStatus") == "Locked" and field(container, "leaseState") == "Leased"
            and field(container, "leaseDuration") == "Infinite"
            and provider_timestamp(field(snapshots, "account", "resource", "properties", "creationTime"))
            == timestamp(registration["created_at"]), "registered account or active lease differs")
    return snapshots


def before(directory, registration_dir, registration, plan, sas, binding, now,
           sibling_plan=None, lease_probe_plan=None, sibling_lease=None):
    config = registration["config"]
    run_id = config["run_id"]
    snapshots = capture_storage_registration(registration_dir, registration, now)
    receipt = readback(registration, plan, now)
    observation = (check(config, snapshots, now(), trial_only=True) if registration["version"] == 2
                   else check(config, snapshots, now()))
    if registration["version"] == 2:
        require(observation is not None, "trial observation unavailable")
        require(isinstance(sibling_plan, dict) and isinstance(lease_probe_plan, dict)
                and isinstance(sibling_lease, str), "sibling cleanup guard unavailable")
        from azure_sibling_cleanup_readback import observe as observe_sibling_cleanup
        sibling_guard = observe_sibling_cleanup(registration, plan, sibling_plan, sibling_lease, lease_probe_plan, now)
    snapshot_age = dt.timedelta(seconds=config["max_snapshot_age_seconds"])
    snapshot_expiry = min(timestamp(field(item, "captured_at")) + snapshot_age for item in snapshots.values())
    deadline = min(timestamp(receipt["valid_until"]), timestamp(registration["deadline"]), snapshot_expiry)
    if registration["version"] == 2:
        deadline = min(deadline, timestamp(sibling_guard["valid_until"]))
    require(receipt["result"] == "schedules_observed" and receipt["run_id"] == run_id
            and timestamp(receipt["observed_at"]) <= now() and now() + PHASE_TIME < deadline,
            "cleanup schedule observation is stale")
    _create(directory, f"{run_id}.cutoff-before.intent", _encoded(binding))
    require(now() + PHASE_TIME < deadline, "schedule expired before dispatch")
    write, etag, _ = blob_request(config, sas, "PUT", BEFORE_KEY)
    report = {"result": "inconclusive", "write": write, "schedules": receipt}
    if registration["version"] == 2:
        report["trial_observation"] = observation
        report["sibling_cleanup_guard"] = sibling_guard
    if write["status"] == 201 and write["request_id"] and etag is not None and now() + REQUEST_TIME < deadline:
        read, same_etag, length = blob_request(config, sas, "HEAD", BEFORE_KEY, etag)
        report["read"] = read
        if (read["status"] == 200 and read["request_id"] and same_etag == etag and length == str(len(BODY))
                and now() < deadline):
            report["result"] = "before_witness_observed"
    return report


def after(directory, registration, plan, sas, binding, job_name, now):
    config = registration["config"]
    run_id = config["run_id"]
    previous = json_payload(private_bytes(directory, f"{run_id}.cutoff-before.intent", MAX_PRIVATE_BYTES))
    positive = json_payload(private_bytes(directory, f"{run_id}.cutoff-before.json", MAX_PRIVATE_BYTES))
    require(previous == binding and field(positive, "result") == "before_witness_observed"
            and field(positive, "run_id") == run_id
            and timestamp(field(positive, "observed_at")) < timestamp(registration["deadline"]),
            "missing before witness or scope/capability changed")
    operation = job_evidence(registration, plan, job_name, now)
    finalizer_start = timestamp(field(plan, "finalizer", "starts"))
    require(now() + PHASE_TIME < finalizer_start, "insufficient time before the finalizer")
    _create(directory, f"{run_id}.cutoff-after.intent", _encoded(binding))
    require(now() + PHASE_TIME < finalizer_start, "finalizer window expired before dispatch")

    read, _, _ = blob_request(config, sas, "HEAD", BEFORE_KEY)
    report = {"result": "inconclusive", "read": read, "cutoff_job": operation}
    if read["status"] == 200:
        report["result"] = "cutoff_witness_failed"
    elif read["container_not_found"] and read["request_id"] and now() + REQUEST_TIME < finalizer_start:
        write, _, _ = blob_request(config, sas, "PUT", LATE_KEY)
        report["late_write"] = write
        if write["status"] == 201:
            report["result"] = "cutoff_witness_failed"
        elif write["container_not_found"] and write["request_id"] and now() < finalizer_start:
            report["result"] = "cutoff_witness_observed"
    return report


def witness(phase, registration_dir, run_id, plan, sas_path, job_name, now,
            sibling_plan=None, lease_probe_plan=None, sibling_lease=None):
    registration = read_registration(registration_dir, run_id)
    config = registration["config"]
    validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container" and config["run_id"] == run_id,
            "witness requires exact disposable run scope")
    require((phase == "before" and job_name is None) or (phase == "after" and job_name is not None),
            "invalid witness phase or cutoff job name")
    finalizer_start = timestamp(field(plan, "finalizer", "starts"))
    lifetime_end = timestamp(field(plan, "finalizer", "group_created")) + dt.timedelta(hours=24)
    sas = load_sas(sas_path, now(), finalizer_start, lifetime_end)
    binding = {field_name: hashlib.sha256(content).hexdigest() for field_name, content in (
        ("sas_sha256", sas), ("registration_sha256", _encoded(registration)), ("plan_sha256", _encoded(plan)),
    )}
    directory = pinned_directory(registration_dir)
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (registration["directory_device"], registration["directory_inode"]),
                "registration directory changed")
        if phase == "before":
            report = before(directory, registration_dir, registration, plan, sas, binding, now,
                            sibling_plan, lease_probe_plan, sibling_lease)
        else:
            report = after(directory, registration, plan, sas, binding, job_name, now)
        report.update(run_id=run_id, observed_at=stamp(now()), primary_endpoint=config["primary_blob_endpoint"])
        _create(directory, f"{run_id}.cutoff-{phase}.json", _encoded(report))
        return report
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("before", "after"))
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    parser.add_argument("owner_plan")
    parser.add_argument("sas_file", help="path of the private disposable writer SAS file")
    parser.add_argument("job_name", nargs="?", help="exact scheduled Blob cutoff job resource name")
    parser.add_argument("--sibling-plan", help="private independent sibling cleanup plan")
    parser.add_argument("--lease-probe-plan", help="private completed lease-verification job plan")
    args = parser.parse_args()
    try:
        result = witness(args.phase, args.registration_directory, args.run_id, load_json(args.owner_plan),
                         args.sas_file, args.job_name, lambda: dt.datetime.now(dt.timezone.utc),
                         load_json(args.sibling_plan) if args.sibling_plan else None,
                         load_json(args.lease_probe_plan) if args.lease_probe_plan else None,
                         os.environ.get("ROCKSTREAM_G02_SIBLING_LEASE_ID"))
    except (Inconclusive, Refused, OSError, ValueError, OverflowError):
        result = {"result": "inconclusive"}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["result"] in ("before_witness_observed", "cutoff_witness_observed") else 2


if __name__ == "__main__":
    sys.exit(main())

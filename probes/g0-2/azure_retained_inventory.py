"""Bounded owner-read inventory of one stopped disposable G0.2 writer prefix."""

import argparse
import datetime as dt
import email.utils
import hashlib
import http.client
import json
import os
import re
import signal
import ssl
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from urllib.parse import urlencode

from azure_cutoff_witness import uuid_text
from azure_empty_group_watchdog import Refused
from azure_preflight import Inconclusive, read_cli_bytes, require, timestamp, validate_config
from azure_schedule_readback import stamp
from watchdog_schedule import pinned_directory, read_registration
from worker_allotments import _create, _encoded

MAX_PAGES = 16
MAX_BYTES = 1_000_000
MAX_SECONDS = 45
MAX_U64 = (1 << 64) - 1
RETAINED_STATES = ("current", "version", "snapshot", "deleted")
LAYOUT_PREFIXES = (
    ("pure-history", "layout-comparison/pure-history/"),
    ("hybrid", "layout-comparison/hybrid/"),
    ("copy-control", "copy-control/"),
    ("synthetic-delta", "synthetic-delta/"),
    ("synthetic-history", "synthetic-history/"),
)
LAYOUT_SCOPES = tuple(scope for scope, _ in LAYOUT_PREFIXES) + ("unattributed",)


def one(parent, name, required=True):
    matches = parent.findall(name)
    require(len(matches) == 1 if required else len(matches) <= 1, "malformed list response")
    return matches[0] if matches else None


def text_of(parent, name, required=True):
    elem = one(parent, name, required)
    if elem is None:
        return None
    require(not elem.attrib and len(elem) == 0, "malformed list response")
    return elem.text or ""


def layout_scope(relative_name):
    for scope, namespace in LAYOUT_PREFIXES:
        if relative_name.startswith(namespace) and len(relative_name) > len(namespace):
            return scope
    return "unattributed"


def empty_totals():
    return {state: {"count": 0, "logical_bytes": 0} for state in RETAINED_STATES}


def parse_page(raw, config, prefix, expected_marker, seen):
    try:
        xml = raw.decode("utf-8", "strict")
        require("<!" not in xml and "\x00" not in xml, "invalid list response")
        root = ET.fromstring(xml)
    except (ET.ParseError, UnicodeError, ValueError):
        raise Inconclusive("invalid list response") from None
    require(root.tag == "EnumerationResults" and root.attrib == {
        "ServiceEndpoint": config["primary_blob_endpoint"], "ContainerName": config["container"]},
        "unexpected list scope")
    require(text_of(root, "Prefix") == prefix and (text_of(root, "Marker", False) or "") == expected_marker,
            "unexpected list continuation")
    blobs = one(root, "Blobs")
    require(not blobs.attrib and not (blobs.text or "").strip() and len(blobs) <= 100, "malformed blob list")
    entries = []
    for blob in blobs:
        require(blob.tag == "Blob" and not blob.attrib, "unknown list entry")
        name = text_of(blob, "Name")
        require(name.startswith(prefix) and len(name) > len(prefix), "blob outside run prefix")
        version = text_of(blob, "VersionId", False)
        snapshot = text_of(blob, "Snapshot", False)
        current = text_of(blob, "IsCurrentVersion", False)
        deleted = text_of(blob, "Deleted", False)
        require(current in (None, "true", "false") and deleted in (None, "true", "false")
                and not (version is not None and snapshot is not None)
                and (current is None if version is None else bool(version))
                and (snapshot is None or snapshot) and text_of(blob, "HasVersionsOnly", False) in (None, "false"),
                "unknown retained state")
        identity = hashlib.sha256(_encoded([name, version, snapshot, deleted == "true"])).hexdigest()
        require(identity not in seen, "duplicate list entry")
        seen.add(identity)
        properties = one(blob, "Properties")
        etag = text_of(properties, "Etag", False)
        modified = text_of(properties, "Last-Modified", False)
        length = text_of(properties, "Content-Length", False)
        if not etag or not modified:
            state, size = "uncommitted_unknown", None
        else:
            require(length is not None and re.fullmatch(r"[0-9]{1,20}", length) and int(length) <= MAX_U64,
                    "unknown retained size")
            size = int(length)
            state = ("deleted" if deleted == "true" else "snapshot" if snapshot is not None else
                     "version" if version is not None and current != "true" else "current")
        entries.append({"identity_sha256": identity, "layout_scope": layout_scope(name[len(prefix):]),
                        "state": state, "logical_bytes": size})
    marker = text_of(root, "NextMarker")
    require(len(marker.encode("utf-8")) <= 4096, "continuation too large")
    return entries, marker


def fetch_page(config, token, prefix, marker, max_bytes, timeout):
    query = {"restype": "container", "comp": "list", "prefix": prefix, "maxresults": "100",
             "include": "snapshots,uncommittedblobs,deleted,versions"}
    if marker:
        query["marker"] = marker
    client_id = str(uuid.uuid4())
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    connection = http.client.HTTPSConnection(f"{config['account']}.blob.core.windows.net", port=443,
                                              timeout=timeout, context=context)
    try:
        connection.request("GET", f"/{config['container']}?{urlencode(query)}", headers={
            "Authorization": "Bearer " + token.decode("ascii"), "x-ms-version": "2023-11-03",
            "x-ms-date": email.utils.formatdate(usegmt=True), "x-ms-client-request-id": client_id,
        })
        response = connection.getresponse()
        ids = [value for key, value in response.getheaders() if key.casefold() == "x-ms-request-id"]
        require(response.status == 200 and len(ids) == 1 and uuid_text(ids[0]), "list request inconclusive")
        # The cap includes a single extra byte to detect oversized pages.
        raw = response.read(max_bytes + 1)
        require(len(raw) <= max_bytes, "inventory byte limit")
        return raw, {"request_id": uuid_text(ids[0]), "client_request_id": client_id,
                     "response_sha256": hashlib.sha256(raw).hexdigest(), "response_bytes": len(raw)}
    finally:
        connection.close()


def run(directory_path, run_id, writers_stopped, now, monotonic=time.monotonic):
    require(writers_stopped, "owner must assert all run writes have stopped")
    registration = read_registration(directory_path, run_id)
    config = registration["config"]
    validate_config(config)
    deadline = timestamp(registration["deadline"])
    require(now() + dt.timedelta(seconds=MAX_SECONDS + 15) < deadline, "insufficient cutoff window")
    directory = pinned_directory(directory_path)
    try:
        info = os.fstat(directory)
        require((info.st_dev, info.st_ino) == (registration["directory_device"], registration["directory_inode"]),
                "registration directory changed")
        _create(directory, f"{run_id}.retained-inventory.intent", _encoded({
            "registration_sha256": hashlib.sha256(_encoded(registration)).hexdigest(), "writers_stopped_asserted": True}))
        token = read_cli_bytes(["az", "account", "get-access-token", "--resource", "https://storage.azure.com/",
                                "--subscription", config["subscription_id"], "--query", "accessToken",
                                "--output", "tsv", "--only-show-errors"]).strip()
        require(1 <= len(token) <= 16384 and re.fullmatch(rb"[A-Za-z0-9._~-]+", token), "invalid owner token")
        prefix = f"rockstream-g02-{run_id}/"
        end = monotonic() + MAX_SECONDS
        marker, seen, markers, pages, entries = "", set(), set(), [], []
        complete = False
        try:
            for _ in range(MAX_PAGES):
                remaining = end - monotonic()
                require(remaining > 0 and now() + dt.timedelta(seconds=remaining) < deadline, "inventory time limit")
                remaining_bytes = MAX_BYTES - sum(page["response_bytes"] for page in pages)
                require(remaining_bytes > 0, "inventory byte limit")
                # This standalone owner CLI uses a process-wide deadline to interrupt
                # slow headers or body reads, not just idle socket timeouts.
                require(signal.getitimer(signal.ITIMER_REAL) == (0.0, 0.0), "existing process timer")
                previous = signal.getsignal(signal.SIGALRM)
                def expired(_signum, _frame):
                    raise Inconclusive("inventory time limit")
                signal.signal(signal.SIGALRM, expired)
                signal.setitimer(signal.ITIMER_REAL, remaining)
                try:
                    raw, receipt = fetch_page(config, token, prefix, marker, remaining_bytes, min(15, remaining))
                finally:
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    signal.signal(signal.SIGALRM, previous)
                require(monotonic() < end and now() < deadline, "inventory time limit")
                items, next_marker = parse_page(raw, config, prefix, marker, seen)
                require(monotonic() < end and now() < deadline, "inventory time limit")
                pages.append(receipt)
                entries.extend(items)
                if not next_marker:
                    complete = True
                    break
                digest = hashlib.sha256(next_marker.encode()).hexdigest()
                require(digest not in markers, "repeated continuation")
                markers.add(digest)
                marker = next_marker
        except (Inconclusive, OSError, http.client.HTTPException, ValueError):
            complete = False
        totals = empty_totals()
        layout_totals = {scope: {"totals": empty_totals(), "uncommitted_blob_count": 0} for scope in LAYOUT_SCOPES}
        unknown = 0
        for entry in entries:
            layout = layout_totals[entry["layout_scope"]]
            size = entry["logical_bytes"]
            if size is None:
                unknown += 1
                layout["uncommitted_blob_count"] += 1
            else:
                state = entry["state"]
                for total in (totals[state], layout["totals"][state]):
                    total["count"] += 1
                    total["logical_bytes"] += size
                    require(total["logical_bytes"] <= MAX_U64, "inventory total overflow")
        report = {"result": "inconclusive", "reason": "uncommitted_block_bytes_unknown" if complete else "incomplete_inventory",
                  "run_id": run_id, "primary_endpoint": config["primary_blob_endpoint"],
                  "prefix_sha256": hashlib.sha256(prefix.encode()).hexdigest(),
                  "registration_sha256": hashlib.sha256(_encoded(registration)).hexdigest(),
                  "writers_stopped_asserted": True, "complete_listing": complete, "pages": pages,
                  "entries": entries, "totals": totals, "layout_totals": layout_totals, "uncommitted_blob_count": unknown,
                  "uncommitted_block_bytes": None, "observed_at": stamp(now())}
        _create(directory, f"{run_id}.retained-inventory.json", _encoded(report))
        return report
    finally:
        os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    parser.add_argument("--writers-stopped", action="store_true", help="owner asserts all run writers have stopped")
    args = parser.parse_args()
    try:
        report = run(args.registration_directory, args.run_id, args.writers_stopped,
                     lambda: dt.datetime.now(dt.timezone.utc))
        result = report["result"]
    except (Inconclusive, Refused, OSError, ValueError, OverflowError, subprocess.SubprocessError, http.client.HTTPException):
        result = "inconclusive"
    print(json.dumps({"result": result}))
    return 2


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Render an independently scheduled, lease-bound disposable sibling cleanup."""

import argparse
import datetime as dt
import email.utils
import hashlib
import http.client
import json
import os
import re
import ssl
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

CONFIG = None  # Replaced by render with the exact disposable sibling scope.
# TOKEN_HELPERS


def need(ok, message):
    if not ok:
        raise ValueError(message)


def stamp(value):
    need(isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value), "invalid time")
    return dt.datetime.fromisoformat(value[:-1] + "+00:00")


def empty_listing(data):
    need(isinstance(data, bytes) and len(data) <= 65536 and b"\x00" not in data and b"<!" not in data,
         "invalid listing")
    root = ET.fromstring(data.decode("utf-8"))
    blobs, markers = root.findall("Blobs"), root.findall("NextMarker")
    need(root.tag == "EnumerationResults" and len(blobs) == len(markers) == 1
         and not list(blobs[0]) and not list(markers[0]) and not (markers[0].text or "").strip(),
         "sibling not proven empty")


def request(account, container, method, token, *, listing=False, lease=None):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_default_certs()
    connection = http.client.HTTPSConnection(account + ".blob.core.windows.net", port=443, timeout=8, context=context)
    path = "/" + container + "?restype=container"
    if listing:
        path += "&comp=list&maxresults=1&include=snapshots%2Cversions%2Cdeleted%2Cdeletedwithversions%2Cuncommittedblobs"
    headers = {"Authorization": "Bearer " + token, "x-ms-version": "2023-11-03",
               "x-ms-date": email.utils.formatdate(usegmt=True), "x-ms-client-request-id": str(uuid.uuid4())}
    if lease is not None:
        headers["x-ms-lease-id"] = lease
    try:
        connection.request(method, path, headers=headers)
        response = connection.getresponse()
        def one(name):
            values = [value for key, value in response.getheaders() if key.casefold() == name]
            return values[0] if len(values) == 1 else None
        body = response.read(65537) if listing else b""
        request_id = one("x-ms-request-id")
        need(isinstance(request_id, str) and str(uuid.UUID(request_id)) == request_id.lower(), "missing request id")
        return response.status, one("x-ms-error-code"), request_id, body
    finally:
        connection.close()


def run(config, now, lease, token, transport=request, sleep=time.sleep):
    start, end = stamp(config["starts"]), stamp(config["expires"])
    need(start <= now() and now() + dt.timedelta(seconds=60) < end, "outside cleanup window")
    need(isinstance(lease, str) and hashlib.sha256(lease.encode()).hexdigest() == config["lease_sha256"],
         "sibling lease mismatch")
    need(isinstance(token, str) and 0 < len(token) <= 16384 and re.fullmatch(r"[A-Za-z0-9._~-]+", token),
         "invalid identity token")
    account, sibling = config["account"], config["sibling"]
    status, _, head_id, _ = transport(account, sibling, "HEAD", token, lease=lease)
    need(status == 200, "sibling lease not verified")
    status, _, list_id, body = transport(account, sibling, "GET", token, listing=True)
    need(status == 200, "sibling listing unavailable")
    empty_listing(body)
    need(now() + dt.timedelta(seconds=46) < end, "cleanup window elapsed")
    status, _, delete_id, _ = transport(account, sibling, "DELETE", token, lease=lease)
    need(status == 202, "sibling deletion not accepted")
    sleep(30)
    need(now() + dt.timedelta(seconds=8) < end, "cleanup verification window elapsed")
    status, code, verify_id, _ = transport(account, sibling, "HEAD", token)
    need(status == 404 and code == "ContainerNotFound", "sibling deletion not verified")
    return {"result": "sibling_absence_observed", "head_id": head_id, "list_id": list_id,
            "delete_id": delete_id, "verify_id": verify_id}


def render(registration, finalizer, starts, expires, lease):
    from azure_empty_group_watchdog import NoRedirect, exchange, managed_identity, unique_object
    from azure_preflight import timestamp, validate_config
    from inspect import getsource
    from watchdog_schedule import valid_lease

    config = registration["config"]
    validate_config(config)
    need(config["cleanup"]["scope"] == "disposable-container" and valid_lease(lease), "invalid sibling scope")
    start, end = stamp(starts), stamp(expires)
    need(stamp(registration["deadline"]) < start and start + dt.timedelta(seconds=60) < end
         and end + dt.timedelta(seconds=120) <= timestamp(finalizer["starts"]), "invalid sibling cleanup window")
    frozen = {"account": config["account"], "sibling": "rockstream-g02-control-" + config["run_id"].replace("-", "")[:8],
              "lease_asset": "rockstream-g02-control-lease-" + config["run_id"],
              "lease_sha256": hashlib.sha256(lease.encode()).hexdigest(), "starts": starts, "expires": expires}
    helper = ("from urllib.error import HTTPError\nfrom urllib.parse import urlencode, urlsplit, urlunsplit\n"
              "from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener\n"
              "ARM = 'https://management.azure.com'\nMAX_BODY = 65536\n" +
              "\n".join(getsource(item) for item in (NoRedirect, unique_object, exchange, managed_identity)))
    source = Path(__file__).read_text(encoding="utf-8")
    marker = "CONFIG = None  # Replaced by render with the exact disposable sibling scope.\n"
    helper_marker = "\n# TOKEN_HELPERS\n"
    need(source.count(marker) == source.count(helper_marker) == 1, "invalid template")
    source = source.replace(marker, "CONFIG = " + repr(frozen) + "\n", 1).replace(helper_marker, "\n" + helper + "\n", 1)
    compile(source, "<sibling-cleanup>", "exec")
    return source


def main():
    if CONFIG is not None:
        try:
            import automationassets
            lease = automationassets.get_automation_variable(CONFIG["lease_asset"])
            token = managed_identity(build_opener(ProxyHandler({}), NoRedirect()), "https://storage.azure.com/")
            result = run(CONFIG, lambda: dt.datetime.now(dt.timezone.utc), lease, token)
        except Exception:
            result = {"result": "inconclusive"}
        print(json.dumps(result, sort_keys=True))
        return 0 if result["result"] == "sibling_absence_observed" else 2
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    parser.add_argument("finalizer_plan")
    parser.add_argument("starts")
    parser.add_argument("expires")
    args = parser.parse_args()
    try:
        from azure_preflight import load_json
        from watchdog_schedule import read_registration
        result = render(read_registration(args.registration_directory, args.run_id), load_json(args.finalizer_plan),
                        args.starts, args.expires, os.environ.get("ROCKSTREAM_G02_SIBLING_LEASE_ID"))
    except Exception:
        print("sibling cleanup render refused", file=sys.stderr)
        return 2
    print(result, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())

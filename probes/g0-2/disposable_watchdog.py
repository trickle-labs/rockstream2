#!/usr/bin/env python3
"""Verify cutoff after deleting one previously registered disposable Azure container."""

import argparse
import email.utils
import http.client
import json
import os
import re
import sys
import time
import uuid

from azure_preflight import Inconclusive, load_json, require, validate_config

CUTOFF_SECONDS = 30
REQUEST_TIMEOUT_SECONDS = 8
AZURE_VERSION = "2023-11-03"


def exchange(account, path, method, headers):
    connection = http.client.HTTPSConnection(
        f"{account}.blob.core.windows.net", timeout=REQUEST_TIMEOUT_SECONDS)
    try:
        connection.request(method, path, headers={**headers, "x-ms-date": email.utils.formatdate(usegmt=True)})
        response = connection.getresponse()
        request_id = response.getheader("x-ms-request-id")
        try:
            request_id = str(uuid.UUID(request_id)) if request_id else None
        except ValueError:
            request_id = None
        code = response.getheader("x-ms-error-code")
        return response.status, code == "ContainerNotFound", request_id
    finally:
        connection.close()


def verify_cutoff(config, lease_id, bearer_token):
    validate_config(config)
    require(config["cleanup"]["scope"] == "disposable-container",
            "watchdog requires disposable container cleanup scope")
    try:
        lease = uuid.UUID(lease_id) if isinstance(lease_id, str) else None
    except ValueError:
        lease = None
    require(lease is not None and lease.version == 4 and str(lease) == lease_id,
            "watchdog requires the registered canonical container lease ID")
    require(isinstance(bearer_token, str) and 0 < len(bearer_token) <= 16384
            and re.fullmatch(r"[A-Za-z0-9._~-]+", bearer_token), "invalid watchdog bearer token")

    path = f"/{config['container']}?restype=container"
    common = {"Authorization": f"Bearer {bearer_token}", "x-ms-version": AZURE_VERSION}
    delete_client_id = str(uuid.uuid4())
    try:
        status, _, delete_id = exchange(config["account"], path, "DELETE", {
            **common, "x-ms-lease-id": lease_id, "x-ms-client-request-id": delete_client_id,
        })
    except (OSError, http.client.HTTPException):
        return {"result": "inconclusive", "reason": "delete response unavailable", "delete_client_request_id": delete_client_id}
    evidence = {"delete_status": status, "delete_request_id": delete_id, "delete_client_request_id": delete_client_id}
    if status != 202:
        return {"result": "inconclusive", "reason": "delete acceptance not observed", **evidence}

    # Start the provider cutoff interval after we observe acceptance.
    time.sleep(CUTOFF_SECONDS)
    try:
        status, container_missing, verification_id = exchange(config["account"], path, "HEAD", common)
    except (OSError, http.client.HTTPException):
        return {"result": "inconclusive", "reason": "verification response unavailable", **evidence}
    evidence.update(verification_status=status, verification_request_id=verification_id)
    if status != 404 or not container_missing:
        return {"result": "inconclusive", "reason": "container absence not verified", **evidence}
    return {"result": "container_cutoff_observed", **evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registered_config", help="frozen config from the verified disposable preflight")
    args = parser.parse_args()
    try:
        result = verify_cutoff(
            load_json(args.registered_config), os.environ.get("ROCKSTREAM_G02_CONTAINER_LEASE_ID"),
            os.environ.get("ROCKSTREAM_G02_WATCHDOG_BEARER_TOKEN"),
        )
    except Inconclusive as error:
        result = {"result": "inconclusive", "reason": str(error)}
    print(json.dumps(result))
    return 0 if result["result"] == "container_cutoff_observed" else 2


if __name__ == "__main__":
    sys.exit(main())

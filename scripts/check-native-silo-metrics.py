"""Check operation accounting against a disposable local Silo endpoint."""
import socket
import time

from native_silo import request, silo

with silo() as store, store.bucket() as bucket:
    base = f"http://127.0.0.1:{bucket.port}/{bucket.name}"
    assert request("PUT", "/hello", value="abc", base=base)[0] == 200
    assert request("GET", "/hello", base=base)[2] == b"abc"
    assert request("GET", "/missing", base=base)[0] == 404
    assert request("GET", "?list-type=2", base=base)[0] == 200
    assert request("DELETE", "/hello", base=base)[0] == 204
    bucket.drain()
    snapshot = bucket.stats()
    operations = snapshot["operations"]
    http = snapshot["wire_operations"]
    assert operations["PUT"]["requests"] == 1 and operations["PUT"]["request_bytes"] == 3
    assert operations["GET"]["requests"] == 2 and operations["GET"]["failed"] == 1
    assert operations["GET"]["statuses"] == {"200": 1, "404": 1}
    assert operations["GET"]["response_bytes"] >= 3
    assert operations["LIST"]["requests"] == 1
    assert operations["DELETE"]["requests"] == 1
    for operation in ("PUT", "GET", "LIST", "DELETE"):
        assert http[operation]["requests"] == operations[operation]["requests"]
        assert http[operation]["request_bytes"] > operations[operation]["request_bytes"]
        assert http[operation]["response_bytes"] > operations[operation]["response_bytes"]
        assert http[operation]["incomplete"] == 0
    with socket.create_connection(("127.0.0.1", bucket.port), timeout=5) as connection:
        connection.sendall(f"PUT /{bucket.name}/partial HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nabc".encode())
        connection.shutdown(socket.SHUT_WR)
        connection.recv(1024)
    deadline = time.monotonic() + 5
    while not bucket.stats()["transport_failures"]:
        if time.monotonic() >= deadline:
            raise AssertionError("partial request was not recorded")
        time.sleep(.01)
    assert bucket.stats()["transport_failures"] == {"incomplete_request": {"PUT": 1}}
    while bucket.stats()["wire_operations"]["PUT"]["incomplete"] != 1:
        if time.monotonic() >= deadline:
            raise AssertionError("partial HTTP upload was not recorded")
        time.sleep(.01)
    print({"operations_before_partial": operations, "http_before_partial": http,
           "http_after_partial": bucket.stats()["wire_operations"]})

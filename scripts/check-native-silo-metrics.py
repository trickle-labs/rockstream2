"""Check operation accounting against a disposable local Silo endpoint."""
from native_silo import request, silo

with silo() as store, store.bucket() as bucket:
    base = f"http://127.0.0.1:{bucket.port}/{bucket.name}"
    assert request("PUT", "/hello", value="abc", base=base)[0] == 200
    assert request("GET", "/hello", base=base)[2] == b"abc"
    assert request("GET", "/missing", base=base)[0] == 404
    assert request("GET", "?list-type=2", base=base)[0] == 200
    assert request("DELETE", "/hello", base=base)[0] == 204
    bucket.drain()
    operations = bucket.stats()["operations"]
    assert operations["PUT"]["requests"] == 1 and operations["PUT"]["request_bytes"] == 3
    assert operations["GET"]["requests"] == 2 and operations["GET"]["failed"] == 1
    assert operations["GET"]["statuses"] == {"200": 1, "404": 1}
    assert operations["GET"]["response_bytes"] >= 3
    assert operations["LIST"]["requests"] == 1
    assert operations["DELETE"]["requests"] == 1
    print(operations)

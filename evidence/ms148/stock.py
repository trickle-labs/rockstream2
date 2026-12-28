import hashlib, json, subprocess, tarfile
from pathlib import Path


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


print("lock", sha(Path("Cargo.lock")))
pins = {
    "slatedb",
    "slatedb-common",
    "slatedb-mirror",
    "slatedb-txn-obj",
    "object_store",
}
packages = json.loads(
    subprocess.check_output(
        [
            "cargo",
            "metadata",
            "--locked",
            "--offline",
            "--format-version",
            "1",
            "--filter-platform",
            "aarch64-apple-darwin",
        ]
    )
)["packages"]
seen = set()
for pkg in packages:
    name = pkg["name"]
    if name not in pins:
        continue
    version = "0.14.3" if name == "object_store" else "0.18.1"
    assert (
        pkg["version"] == version
        and pkg["source"] == "registry+https://github.com/rust-lang/crates.io-index"
    ), pkg["id"]
    path = Path(pkg["manifest_path"]).parent
    archive = path.parents[2] / "cache" / path.parent.name / (path.name + ".crate")
    digest = sha(archive)
    if name == "slatedb":
        assert (
            digest == "371b0832486277108a130202eb2ce404e5ac426edd1490b5b973ca2d561b6055"
        )
    header = (
        'name = "'
        + name
        + '"\nversion = "'
        + version
        + '"\nsource = "'
        + pkg["source"]
        + '"\nchecksum = "'
        + digest
        + '"'
    )
    assert header in Path("Cargo.lock").read_text()
    with tarfile.open(archive) as f:
        files = {p.name for p in f if p.isfile()}
        assert {
            str(p.relative_to(path.parent))
            for p in path.rglob("*")
            if p.is_file() and p.name != ".cargo-ok"
        } == files
        for item in files:
            assert (path.parent / item).read_bytes() == f.extractfile(item).read(), item
    seen.add(name)
    print(pkg["id"], digest, len(files))
assert seen == pins

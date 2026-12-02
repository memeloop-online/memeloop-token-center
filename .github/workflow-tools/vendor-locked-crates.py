"""Fetch the Cargo.lock Crates.io artifacts by their lockfile checksums."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tomllib

target = Path(sys.argv[1])
target.mkdir(parents=True, exist_ok=True)
packages = tomllib.loads(Path("Cargo.lock").read_text())["package"]

def install(package):
    src = package.get("source")
    if src is None:
        return
    if src != "registry+https://github.com/rust-lang/crates.io-index":
        raise ValueError("Unsupported package source")
    name, version, checksum = (package[k] for k in ("name", "version", "checksum"))
    assert re.fullmatch(r"[A-Za-z0-9_.+-]+", name) and re.fullmatch(r"[A-Za-z0-9_.+-]+", version)
    archive = subprocess.check_output([
        "curl", "--fail", "--silent", "--show-error", "--connect-timeout", "10", "--max-time", "60",
        "--retry", "2", "--retry-all-errors", "--proto", "=https",
        f"https://static.crates.io/crates/{name}/{name}-{version}.crate",
    ])
    if sha256(archive).hexdigest() != checksum:
        raise ValueError(f"Cargo.lock checksum mismatch: {name} {version}")
    folder = target / f"{name}-{version}"
    folder.mkdir(exist_ok=False)
    files = {}
    with tarfile.open(fileobj=BytesIO(archive)) as crate:
        for item in crate.getmembers():
            parts = Path(item.name).parts
            if len(parts) < 2 or parts[0] != folder.name or ".." in parts:
                raise ValueError(f"Unexpected archive path in {name} {version}")
            if item.isdir():
                continue
            if not item.isfile():
                raise ValueError(f"Unexpected archive entry in {name} {version}")
            relative = Path(*parts[1:])
            dest = folder / relative
            dest.parent.mkdir(parents=True, exist_ok=True)
            data = crate.extractfile(item).read()
            dest.write_bytes(data)
            files[relative.as_posix()] = sha256(data).hexdigest()
    (folder / ".cargo-checksum.json").write_text(json.dumps({"files": files, "package": checksum}))

with ThreadPoolExecutor(max_workers=10) as pool:
    list(pool.map(install, packages))

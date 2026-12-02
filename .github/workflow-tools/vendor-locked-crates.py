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
archives = Path(sys.argv[2])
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
    archive_path = archives / f"{name}-{version}.crate"
    if archives.is_dir():
        archive = archive_path.read_bytes()
    else:
        archive_path = target / f"{name}-{version}.crate.partial"
        url = f"https://static.crates.io/crates/{name}/{name}-{version}.crate"
        for attempt in range(5):
            result = subprocess.run([
                "curl", "--fail", "--silent", "--show-error", "--connect-timeout", "20",
                "--max-time", "120", "--http1.1", "--continue-at", "-", "--proto", "=https",
                "--output", str(archive_path), url,
            ])
            if result.returncode == 0:
                break
            if result.returncode == 33:
                archive_path.unlink(missing_ok=True)
        archive = archive_path.read_bytes()
        archive_path.unlink()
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
            dest.chmod(0o755 if item.mode & 0o111 else 0o644)
            files[relative.as_posix()] = sha256(data).hexdigest()
    (folder / ".cargo-checksum.json").write_text(json.dumps({"files": files, "package": checksum}))

with ThreadPoolExecutor(max_workers=6) as pool:
    list(pool.map(install, packages))

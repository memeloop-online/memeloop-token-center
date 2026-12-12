"""Download and verify a pinned immutable package from a public GitHub Actions run."""
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import re
import stat
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen
from zipfile import ZipFile

API = "https://api.github.com"
MAX_ARCHIVE = 16 * 1024 * 1024
FILES = {"plugin.json": 1024 * 1024, "plugin.wasm": 12 * 1024 * 1024, "SHA256SUMS": 1024}


def checked(condition, message):
    if not condition:
        raise ValueError(message)


def read(url, maximum, *, authenticate=True):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "verified-actions-package"}
    token = os.getenv("GH_TOKEN") if authenticate else None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    with urlopen(Request(url, headers=headers), timeout=30) as response:
        data = response.read(maximum + 1)
    checked(len(data) <= maximum, "GitHub response exceeds configured bound")
    return data


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def signed_download(path):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "verified-actions-package"}
    if token := os.getenv("GH_TOKEN"):
        headers["Authorization"] = f"Bearer {token}"
    try:
        with build_opener(NoRedirect()).open(Request(f"{API}{path}", headers=headers), timeout=30):
            raise ValueError("expected a GitHub artifact download redirect")
    except HTTPError as error:
        checked(error.code == 302, "GitHub did not issue an artifact download URL")
        location = error.headers["Location"]
    checked(urlsplit(location).scheme == "https", "artifact download URL must use HTTPS")
    return read(location, MAX_ARCHIVE, authenticate=False)


def metadata(path):
    return json.loads(read(f"{API}{path}", 1024 * 1024))


def main():
    repository, workflow, run_id, head, artifact_id, digest, output = sys.argv[1:]
    checked(re.fullmatch(r"memeloop-online/[a-z0-9-]+", repository), "invalid repository")
    checked(re.fullmatch(r"[a-z0-9-]+[.]yml", workflow), "invalid workflow")
    checked(run_id.isdecimal() and artifact_id.isdecimal(), "invalid run or artifact ID")
    checked(re.fullmatch(r"[a-f0-9]{40}", head), "invalid source commit")
    checked(re.fullmatch(r"sha256:[a-f0-9]{64}", digest), "invalid artifact digest")
    repo_api = f"/repos/{repository}"
    run = metadata(f"{repo_api}/actions/runs/{run_id}")
    trusted_workflow = metadata(f"{repo_api}/actions/workflows/{workflow}")
    checked(
        run["id"] == int(run_id)
        and run["workflow_id"] == trusted_workflow["id"]
        and run["path"] == f".github/workflows/{workflow}"
        and run["repository"]["full_name"] == repository
        and run["head_repository"]["full_name"] == repository
        and run["head_branch"] == "master"
        and run["head_sha"] == head
        and run["event"] in {"push", "workflow_dispatch"}
        and run["status"] == "completed"
        and run["conclusion"] == "success",
        "artifact run does not match the trusted workflow and source",
    )
    artifact = metadata(f"{repo_api}/actions/artifacts/{artifact_id}")
    checked(
        artifact["id"] == int(artifact_id)
        and artifact["name"] == f"cursor-catalog-package-{head}"
        and artifact["workflow_run"]["id"] == int(run_id)
        and artifact["workflow_run"]["head_sha"] == head
        and not artifact["expired"]
        and artifact["digest"] == digest,
        "artifact metadata does not match the pin",
    )
    # The public archive endpoint redirects to a signed download URL. No
    # credentials accompany the request or carry to the redirect target.
    archive = signed_download(f"{repo_api}/actions/artifacts/{artifact_id}/zip")
    checked(f"sha256:{sha256(archive).hexdigest()}" == digest, "artifact archive checksum mismatch")
    with ZipFile(BytesIO(archive)) as package:
        entries = package.infolist()
        checked(len(entries) == len(FILES) and {entry.filename for entry in entries} == set(FILES), "unexpected artifact inventory")
        files = {}
        for entry in entries:
            mode = stat.S_IFMT(entry.external_attr >> 16)
            checked(not entry.is_dir() and mode in (0, stat.S_IFREG), "artifact member is not regular")
            checked(0 < entry.file_size <= FILES[entry.filename], "artifact member exceeds configured bound")
            files[entry.filename] = package.read(entry)
    expected = "".join(f"{sha256(files[name]).hexdigest()}  {name}\n" for name in ("plugin.json", "plugin.wasm"))
    checked(files["SHA256SUMS"] == expected.encode(), "package file checksum mismatch")
    destination = Path(output)
    destination.mkdir()
    for name, data in files.items():
        with (destination / name).open("xb") as result:
            result.write(data)


if __name__ == "__main__":
    main()

"""Verify the exact tested image survives conversion to a local OCI archive."""
import hashlib
import json
import os
import sys
import tarfile

archive, expected_config, evidence_dir = sys.argv[1:]
with tarfile.open(archive, "r:*") as tar:
    def read(name):
        member = tar.getmember(name)
        if not member.isfile():
            raise ValueError(f"not a regular OCI member: {name}")
        return tar.extractfile(member).read()

    def blob(descriptor):
        algorithm, digest = descriptor["digest"].split(":", 1)
        if algorithm != "sha256" or len(digest) != 64:
            raise ValueError("unexpected OCI digest")
        stream = tar.extractfile(tar.getmember(f"blobs/sha256/{digest}"))
        if stream is None:
            raise ValueError("missing OCI blob")
        h = hashlib.sha256()
        size = 0
        chunks = []
        while chunk := stream.read(1024 * 1024):
            h.update(chunk)
            size += len(chunk)
            if descriptor.get("mediaType", "").endswith(("manifest.v1+json", "config.v1+json")):
                chunks.append(chunk)
        if h.hexdigest() != digest or size != descriptor["size"]:
            raise ValueError("OCI blob digest or length mismatch")
        return b"".join(chunks)

    index = json.loads(read("index.json"))
    if len(index["manifests"]) != 1:
        raise ValueError("expected one image manifest")
    descriptor = index["manifests"][0]
    manifest_bytes = blob(descriptor)
    manifest = json.loads(manifest_bytes)
    if manifest["config"]["digest"] != expected_config:
        raise ValueError("OCI config digest differs from tested Docker image ID")
    config = json.loads(blob(manifest["config"]))
    if config.get("os") != "linux" or config.get("architecture") != "amd64":
        raise ValueError("OCI platform is not linux/amd64")
    for layer in manifest["layers"]:
        blob(layer)
    with open(os.path.join(evidence_dir, "oci-manifest.json"), "wb") as output:
        output.write(manifest_bytes)
    with open(os.path.join(evidence_dir, "oci-manifest-digest.txt"), "w", encoding="utf-8") as output:
        output.write(descriptor["digest"] + "\n")
    print(f"Verified OCI manifest {descriptor['digest']} and tested image {expected_config}")

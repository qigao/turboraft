"""Index the installed SDKs produced by the native release matrix."""
import hashlib
import json
import os
from pathlib import Path
import posixpath
import tarfile


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


version = os.environ["RELEASE_VERSION"]
dist = Path("dist")
modules = json.loads(Path("raft/module.json").read_bytes())["targets"]
libraries = [name for name, module in modules.items()
             if module["kind"] == "static" and not module.get("testOnly")]
sdks = []
checksums = []
for profile in ("linux-gcc-x64", "linux-clang-arm64", "macos-clang-arm64", "windows-msvc-x64"):
    path = dist / f"turboraft-{version}-{profile}.tar.gz"
    manifest_path = "share/slate/turboraft/module.json"
    required = {
        "include/turboraft/raft_core.h",
        manifest_path,
        "share/turboraft/schema/turboraft_node.schema",
        "share/turboraft/abi/PUBLIC_CALLBACK_CONTRACTS.json",
        "LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md",
    }
    with tarfile.open(path, "r:gz") as archive:
        files = {entry.name.removeprefix("./"): entry for entry in archive if entry.isfile() and entry.size}
        manifest = files[manifest_path]
        targets = json.load(archive.extractfile(manifest))["targets"]
        for name in libraries:
            library = f"{name}.lib" if profile == "windows-msvc-x64" else f"lib{name}.a"
            required.add(f"lib/{library}")
            target = targets[name]
            imports = [posixpath.normpath(posixpath.join(
                posixpath.dirname(manifest_path), target["provider"]["root"], link
            )) for link in target["public"]["libs"]]
            if imports != [f"lib/{library}"]:
                raise ValueError(f"{path}: incorrect import for {name}")
    if missing := required - files.keys():
        raise ValueError(f"{path}: missing SDK files {sorted(missing)}")
    digest = sha256(path)
    sdks.append({"profile": profile, "asset": path.name, "size": path.stat().st_size, "sha256": digest})
    checksums.append(f"{digest}  {path.name}")

manifest = {
    "repository": os.environ["GITHUB_REPOSITORY"],
    "version": version,
    "commit": os.environ["GITHUB_SHA"],
    "producer_run": int(os.environ["GITHUB_RUN_ID"]),
    "dependencies": {key: os.environ[key + "_VERSION"] for key in (
        "VCPKG_CACHE", "SALTS_BASE", "CMETA", "SALTS_CNET", "SALTS_UTILS", "CHTTP"
    )},
    "test_dependencies": {"TURBODB": os.environ["TURBODB_VERSION"]},
    "sdks": sdks,
}
index = dist / f"turboraft-{version}-manifest.json"
index.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
checksums.append(f"{sha256(index)}  {index.name}")
(dist / "SHA256SUMS").write_text("\n".join(checksums) + "\n", encoding="utf-8")

"""Pack each tested Release SDK and index the complete matrix before publication."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import subprocess
import tarfile


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


version = json.loads(Path("slate.json").read_bytes())["version"]
modules = json.loads(Path("raft/module.json").read_bytes())["targets"]
libraries = [name for name, module in modules.items()
             if module["kind"] == "static" and not module.get("testOnly")]
profiles = json.loads(Path(".github/ci/native-profiles.json").read_bytes())
releases = {lane["name"]: lane for lane in profiles if lane["preset"] == "release"}
manifest_path = "share/slate/turboraft/module.json"
inputs_path = "share/turboraft/sdk-inputs.json"
salts = ("SALTS_BASE", "CMETA", "SALTS_CNET", "SALTS_UTILS")


def pack_sdk(stage, lane, path):
    prefix = "TURBORAFT_MSVC_" if lane["compiler"] == "msvc" else ""
    inputs = {key: json.loads(Path(os.environ[prefix + key + "_ROOT"], "sdk-restore-receipt.json").read_bytes())
              for key in salts}
    commit = subprocess.check_output(["git", "-C", "build/upstream/chttp", "rev-parse", "HEAD"], text=True)
    inputs["CHTTP"] = {"version": os.environ["CHTTP_VERSION"], "source": commit.strip()}
    (stage / inputs_path).write_text(json.dumps(inputs, indent=2) + "\n", encoding="utf-8")

    # Linux triplets can represent both GCC and Clang. A release archive
    # is qualified with only one compiler and its matching upstream SDKs.
    manifest = json.loads((stage / manifest_path).read_bytes())
    for name in libraries:
        when = manifest["targets"][name]["when"]
        if lane["compiler"] not in when["driver"]:
            raise ValueError(f"{path}: incompatible compiler for {name}")
        when["driver"] = [lane["compiler"]]
    (stage / manifest_path).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    subprocess.run(["slate", "fs", "pack", "-C", stage, path, *sorted(p.name for p in stage.iterdir())],
                   check=True)


def inspect_sdk(lane, path):
    profile = lane["name"]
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
        inputs = json.load(archive.extractfile(files[inputs_path]))
        for key in (*salts, "CHTTP"):
            record = inputs[key]
            if (record["version"] != os.environ[key + "_VERSION"]
                    or not re.fullmatch(r"[0-9a-f]{40}", record["source"])):
                raise ValueError(f"{profile}: incorrect {key} release")
            if key == "CHTTP":
                continue
            expected = lane["cnet" if key == "SALTS_CNET" else "sdk"]
            if (record["profile"] != expected or record["producer"] <= 0
                    or not re.fullmatch(r"[0-9a-f]{64}", record["sha256"])):
                raise ValueError(f"{profile}: incorrect {key} receipt")
        for name in libraries:
            library = f"{name}.lib" if lane["compiler"] == "msvc" else f"lib{name}.a"
            required.add(f"lib/{library}")
            target = targets[name]
            platform, arch = lane["host"].split("-")
            if target["when"] != {"os": platform, "arch": arch, "driver": [lane["compiler"]]}:
                raise ValueError(f"{path}: incorrect platform or compiler for {name}")
            imports = [posixpath.normpath(posixpath.join(
                posixpath.dirname(manifest_path), target["provider"]["root"], link
            )) for link in target["public"]["libs"]]
            if imports != [f"lib/{library}"]:
                raise ValueError(f"{path}: incorrect import for {name}")
    if missing := required - files.keys():
        raise ValueError(f"{path}: missing SDK files {sorted(missing)}")
    return {"profile": profile, "asset": path.name, "size": path.stat().st_size,
            "sha256": sha256(path), "inputs": inputs}


def publish_index(dist):
    if os.environ["RELEASE_VERSION"] != version:
        raise ValueError("Slate project version differs from the requested release")
    sdks = [inspect_sdk(lane, dist / f"turboraft-{version}-{profile}.tar.gz")
            for profile, lane in releases.items()]
    manifest = {
        "repository": os.environ["GITHUB_REPOSITORY"],
        "version": version,
        "commit": os.environ["GITHUB_SHA"],
        "producer_run": int(os.environ["GITHUB_RUN_ID"]),
        "dependencies": {key: os.environ[key + "_VERSION"] for key in ("VCPKG_CACHE", *salts, "CHTTP")},
        "test_dependencies": {"TURBODB": os.environ["TURBODB_VERSION"]},
        "sdks": sdks,
    }
    index = dist / f"turboraft-{version}-manifest.json"
    index.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    checksums = [f"{sdk['sha256']}  {sdk['asset']}" for sdk in sdks]
    checksums.append(f"{sha256(index)}  {index.name}")
    (dist / "SHA256SUMS").write_text("\n".join(checksums) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--pack", choices=releases)
    parser.add_argument("--stage", type=Path, default=Path("build/ci/stage"))
    args = parser.parse_args()
    if args.pack:
        archive = args.stage.parent / f"turboraft-{version}-{args.pack}.tar.gz"
        pack_sdk(args.stage, releases[args.pack], archive)
        print(json.dumps(inspect_sdk(releases[args.pack], archive)))
    else:
        publish_index(Path("dist"))

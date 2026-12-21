"""Resolve and restore the upstream SDKs for one native TurboRaft compiler profile."""
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile


def api(repo, path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/qigao/{repo}/{path}"]))


def fetch(release, name):
    asset, = (item for item in release["assets"] if item["name"] == name)
    digest = asset["digest"].removeprefix("sha256:")
    path = downloads / name
    transport.verified_download(asset["browser_download_url"], path, digest, asset["size"])
    return path, digest


def qualify_producer(repo, manifest):
    if repo == "salts-utils":
        run_id = manifest["producer_run"]
        attempt = int(manifest["producer_attempt"])
    else:
        ci = manifest["ci"]
        run_id = ci["runId"]
        attempt = int(ci["attempt"] if repo == "salts-base" else ci["runAttempt"])
    run = api(repo, f"actions/runs/{run_id}/attempts/{attempt}")
    if run["conclusion"] != "success" or run["run_attempt"] != attempt:
        raise ValueError(f"{repo}: SDK producer attempt failed qualification")
    if repo == "salts-cnet":
        matched = run["head_sha"] == manifest["commit"]
    else:
        tree = manifest["tree"] if repo == "salts-utils" else manifest["sourceTree"]
        matched = api(repo, "git/commits/" + run["head_sha"])["tree"]["sha"] == tree
    if not matched:
        raise ValueError(f"{repo}: SDK producer did not qualify this source")
    return int(run_id)


def require_input(repo, sdk, name, receipt):
    # A release may have been rebuilt under the same version. Match the
    # dependency actually used by the producer, including its archive.
    upstream = sdk["sdk_manifest"][name]
    if any(upstream[k] != receipt[k] for k in ("version", "profile", "source", "producer", "sha256")):
        raise ValueError(f"{repo}: {name} input differs from the selected SDK receipt")


def restore(repo, key, profile, *, base_input=None, cmeta_input=None, cnet_input=None):
    version = os.environ[key + "_VERSION"]
    release = api(repo, "releases/tags/v" + version)
    if release["draft"] or release["prerelease"] or release["tag_name"] != "v" + version:
        raise ValueError(f"{repo}: expected stable release {version}")
    metadata, _ = fetch(release, f"{repo}-{version}-manifest.json")
    manifest = json.loads(metadata.read_bytes())
    camel = repo in ("salts-base", "cmeta")
    identity = "https://github.com/qigao/" + repo if camel else "qigao/" + repo
    if manifest["repository"] != identity or manifest["version"] != version:
        raise ValueError(f"{repo}: release manifest identity mismatch")
    ref = api(repo, f"git/ref/tags/v{version}")["object"]
    if ref["type"] == "tag":
        ref = api(repo, "git/tags/" + ref["sha"])["object"]
    if ref["sha"] != manifest["commit"]:
        raise ValueError(f"{repo}: release tag differs from the manifest commit")
    producer = qualify_producer(repo, manifest)
    cache = os.environ["VCPKG_CACHE_VERSION"]
    base = os.environ["SALTS_BASE_VERSION"]
    if repo == "salts-base":
        matched = manifest["dependencies"]["release"] == "v" + cache
    elif repo == "salts-cnet":
        # CNet publishes a cache source commit, independent of our binary bundle.
        source = manifest["cache_source"]
        matched = (manifest["base_version"] == base and re.fullmatch(r"[0-9a-f]{40}", source)
                   and api("vcpkg-cache", f"git/commits/{source}")["sha"] == source)
    else:
        deps = manifest["dependencies"]
        matched = (deps["SaltsBase"], deps["vcpkg-cache"]) == (base, cache)
        if repo == "cmeta":
            matched = matched and (deps["SaltsCNet"], deps["SaltsCNetSource"]) == (
                cnet_input["version"], cnet_input["source"])
        if repo == "salts-utils":
            matched = matched and (deps["CMeta"], deps["cmetaCommit"]) == (
                cmeta_input["version"], cmeta_input["source"])
    if not matched:
        raise ValueError(f"{repo}: SDK composition differs from .env")

    # CNet qualifies this instrumentation profile without publishing a release archive.
    if repo == "salts-cnet" and profile == "linux-x64-asan-ubsan":
        with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as output:
            print(f"SALTS_CNET_SOURCE_COMMIT={manifest['commit']}", file=output)
            print(f"SALTS_CNET_PRODUCER={producer}", file=output)
        return {"version": version, "source": manifest["commit"]}

    selector = "platform" if camel else "profile"
    sdk, = (entry for entry in manifest["sdks"] if entry[selector] == profile)
    if repo in ("cmeta", "salts-utils"):
        require_input(repo, sdk, "base", base_input)
    if repo == "cmeta":
        embedded = sdk["sdk_manifest"]
        if (embedded["core_test_version"], embedded["core_test_ref"]) != (
                cnet_input["version"], cnet_input["source"]):
            raise ValueError(f"{repo}: tested CNet source differs from selected release")
    if repo == "salts-utils":
        require_input(repo, sdk, "cmeta", cmeta_input)
    if repo == "salts-cnet":
        embedded = sdk["sdk_manifest"]
        if (embedded["base_version"], embedded["cache_source"], embedded["source"],
                embedded["profile"], embedded["version"], embedded["triplet"]) != (
                base, source, manifest["commit"], profile, version, os.environ["VCPKG_TARGET_TRIPLET"]):
            raise ValueError(f"{repo}: SDK archive composition differs from .env")
    archive, digest = fetch(release, sdk["file"])
    if digest != sdk["sha256"] or archive.stat().st_size != sdk["sizeBytes"]:
        raise ValueError(f"{repo}: manifest size or digest differs from release asset")
    root = Path("build/dependencies", f"{repo}-{version}-{profile}-{digest[:12]}").resolve()
    root.mkdir(parents=True)
    with tarfile.open(archive) as package:
        package.extractall(root, filter="data")
    receipt = {"version": version, "profile": profile, "source": manifest["commit"],
               "producer": producer, "sha256": digest}
    (root / "sdk-restore-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as output:
        print(f"{key}_ROOT={root.as_posix()}", file=output)
    print(f"{repo} {version} {profile} {digest}", flush=True)
    return receipt


if __name__ == "__main__":
    sdk_profile, cnet_profile = sys.argv[1:]
    downloads = Path("build/sdk-downloads")
    downloads.mkdir(parents=True, exist_ok=True)
    module = Path(os.environ["VCPKG_CACHE_REPOSITORY_ROOT"], "scripts/setup-compiler-toolchain.py")
    spec = importlib.util.spec_from_file_location("transport", module)
    transport = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(transport)
    base = restore("salts-base", "SALTS_BASE", sdk_profile)
    cnet = restore("salts-cnet", "SALTS_CNET", cnet_profile)
    cmeta = restore("cmeta", "CMETA", sdk_profile, base_input=base, cnet_input=cnet)
    restore("salts-utils", "SALTS_UTILS", sdk_profile, base_input=base, cmeta_input=cmeta)

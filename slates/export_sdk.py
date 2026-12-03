"""Describe the installed static archives using the producer's dependency graph.

Upstream SDKs are supplied separately. A Slate companion manifest preserves
those dependencies without repackaging their libraries and headers.
"""
import json
from pathlib import Path
import sys


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


root, output, core_archive, triplet_root = map(Path, sys.argv[1:])
modules = read(root / "raft/module.json")["targets"]
upstream = read(root / "third_party/module.json")["targets"]
platforms = read(root / "slates/Platforms.json")
platform, = [p for p in platforms["platforms"].values()
             if any(c["vcpkgTriplet"] == triplet_root.name for c in p["toolchains"])]
drivers = [platforms["toolchains"][c["id"]]["driver"] for c in platform["toolchains"]
           if c["vcpkgTriplet"] == triplet_root.name]
when = {"os": platform["os"], "arch": platform["arch"], "driver": sorted(set(drivers))}

libraries = {name: m for name, m in modules.items()
             if m["kind"] == "static" and not m.get("testOnly")}

targets = {}
for name, module in libraries.items():
    archive = core_archive.name.replace("turboraft_core", name)
    public = module["public"].get("deps", [])
    private = [dep for dep in module.get("private", {}).get("deps", [])
               if dep != "turboraft_build_options"]
    targets[name] = {
        "provider": {"root": "../../.."}, "when": when,
        "public": {"requiredIncludeDirs": ["include"], "libs": [f"lib/{archive}"], "deps": public},
        "private": {"deps": private},
    }


def sdk_dependency(name):
    if name in libraries:
        return name
    # Slate target names are global in the consuming project.
    sdk_name = "turboraft_sdk_" + name
    if sdk_name not in targets:
        targets[sdk_name] = upstream[name]
        rewrite_dependencies(targets[sdk_name])
    return sdk_name


def rewrite_dependencies(module):
    for settings in [module, *module.get("variants", [])]:
        if "runtimeDeps" in settings:
            settings["runtimeDeps"] = [sdk_dependency(dep) for dep in settings["runtimeDeps"]]
        for scope in ("public", "private"):
            usage = settings.get(scope, {})
            if "deps" in usage:
                usage["deps"] = [sdk_dependency(dep) for dep in usage["deps"]]


for name in libraries:
    rewrite_dependencies(targets[name])

output.mkdir(parents=True, exist_ok=True)
(output / "module.json").write_text(json.dumps({"targets": targets}, indent=2) + "\n", encoding="utf-8")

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

# These are the target names exposed by the original find_package contract.
aliases = {
    "saltsbase_core": "Salts::Core", "cmeta_cstl": "CMeta::CSTL",
    "cmeta_cmeta": "CMeta::CMeta", "cmeta_cflow": "CMeta::CFlow",
    "saltsutils_databind": "Salts::DataBind", "saltscnet_crypto": "Salts::Crypto",
    "saltscnet_cnet": "Salts::CNet", "chttp_app": "CHttp::App",
    "turboraft_xxhash": "xxHash::xxhash",
}
libraries = {name: m for name, m in modules.items()
             if m["kind"] == "static" and not m.get("testOnly")}
for name in libraries:
    words = name.removeprefix("turboraft_").split("_")
    aliases[name] = "TurboRaft::" + "".join(
        {"cflow": "CFlow", "cnet": "CNet"}.get(word, word.title()) for word in words)

targets = {}
config = ["include_guard(DIRECTORY)",
          'get_filename_component(_turboraft_prefix "${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)']
for name, module in libraries.items():
    archive = core_archive.name.replace("turboraft_core", name)
    public = module["public"].get("deps", [])
    private = [dep for dep in module.get("private", {}).get("deps", [])
               if dep != "turboraft_build_options"]
    targets[name] = {"kind": "prebuilt", "when": when, "public": {
        "requiredIncludeDirs": ["../../../include"], "libs": [f"../../../lib/{archive}"],
        "deps": public}, "private": {"deps": private}}
    links = [aliases[dep] for dep in public] + [f"$<LINK_ONLY:{aliases[dep]}>" for dep in private]
    target = aliases[name]
    config += [f"if(NOT TARGET {target})",
               f"  add_library({target} STATIC IMPORTED)",
               f"  set_target_properties({target} PROPERTIES",
               f'    IMPORTED_LOCATION "${{_turboraft_prefix}}/lib/{archive}"',
               '    INTERFACE_INCLUDE_DIRECTORIES "${_turboraft_prefix}/include"',
               f'    INTERFACE_LINK_LIBRARIES "{";".join(links)}")', "endif()"]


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
config.append("unset(_turboraft_prefix)")
(output / "TurboRaftConfig.cmake").write_text("\n".join(config) + "\n", encoding="utf-8")
version = read(root / "slate.json")["version"]
template = (root / "slates/TurboRaftConfigVersion.cmake.in").read_text(encoding="utf-8")
(output / "TurboRaftConfigVersion.cmake").write_text(template.replace("@VERSION@", version), encoding="utf-8")

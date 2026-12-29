#!/usr/bin/env python3
"""Lists the crates that velocior is built from, as CycloneDX 1.6 JSON. packaging/archives.Dockerfile runs it:

    cargo metadata --locked --format-version 1 --filter-platform TARGET | packaging/components.py

The checksums come from Cargo.lock in the current folder. Crates that only tests use are left out, and those that only help to compile
are marked with the scope "excluded". There is no date in the list, so the same Cargo.lock gives the same bytes.
"""

import json
import re
import sys
import tomllib
from pathlib import Path
from urllib.parse import quote

metadata = json.load(sys.stdin)
packages = {package["id"]: package for package in metadata["packages"]}
dependencies = {node["id"]: node["deps"] for node in metadata["resolve"]["nodes"]}
features = {node["id"]: node["features"] for node in metadata["resolve"]["nodes"]}
with open("Cargo.lock", "rb") as lock:
    checksums = {(p["name"], p["version"]): p.get("checksum") for p in tomllib.load(lock)["package"]}


def component(kind, package):
    name, version = package["name"], package["version"]
    entry = {"type": kind, "name": name, "version": version}
    if checksum := checksums[name, version]:
        entry["hashes"] = [{"alg": "SHA-256", "content": checksum}]
    # Older crates write MIT/Apache-2.0, which means the same. Only our own licence has no short name of its own.
    expression = package["license"] if checksum else "LicenseRef-PolyForm-Perimeter-1.0.1"
    entry["licenses"] = [{"expression": expression.replace("/", " OR ")}]
    entry["purl"] = f"pkg:cargo/{name}@{quote(version)}"
    return entry


def reached(first, kinds):
    """Everything that these crates need, over dependencies of these kinds."""
    found, todo = set(first), list(first)
    while todo:
        for dependency in dependencies[todo.pop()]:
            if dependency["pkg"] not in found and any(kind["kind"] in kinds for kind in dependency["dep_kinds"]):
                found.add(dependency["pkg"])
                todo.append(dependency["pkg"])
    return found


def crate(id):
    entry = component("library", packages[id])
    if id not in inside:
        # It only helps to compile.
        entry["scope"] = "excluded"
    if entry["name"] == "libmimalloc-sys":
        entry["components"] = [c_library(id)]
    return entry


def c_library(id):
    """The allocator is written in C. Its crate brings the source of two versions along, and a feature selects one."""
    source = "v2" if "v2" in features[id] else "v3"
    header = Path(packages[id]["manifest_path"]).parent / "c_src/mimalloc" / source / "include/mimalloc.h"
    number = int(re.search(r"#define MI_MALLOC_VERSION (\d+)", header.read_text())[1])
    version = f"{number // 10000}.{number // 100 % 100}.{number % 100}"
    return {
        "type": "library",
        "name": "mimalloc",
        "version": version,
        "licenses": [{"expression": "MIT"}],
        "purl": f"pkg:github/microsoft/mimalloc@v{version}",
    }


program = metadata["resolve"]["root"]
inside = reached([program], [None])
crates = sorted(reached([program], [None, "build"]) - {program}, key=lambda id: (packages[id]["name"], packages[id]["version"]))
json.dump(
    {
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {"component": component("application", packages[program])},
        "components": [crate(id) for id in crates],
    },
    sys.stdout,
    indent=2,
)
print()

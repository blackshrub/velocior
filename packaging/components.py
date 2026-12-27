#!/usr/bin/env python3
"""Lists the crates that velocior is built from, as CycloneDX 1.6 JSON. packaging/archives.Dockerfile runs it:

    cargo metadata --locked --format-version 1 --filter-platform TARGET | packaging/components.py

The checksums come from Cargo.lock in the current folder. Crates that only tests use are left out. There is no date in the list, so
the same Cargo.lock gives the same bytes.
"""

import json
import sys
import tomllib
from urllib.parse import quote

metadata = json.load(sys.stdin)
packages = {package["id"]: package for package in metadata["packages"]}
dependencies = {node["id"]: node["deps"] for node in metadata["resolve"]["nodes"]}
with open("Cargo.lock", "rb") as lock:
    checksums = {(p["name"], p["version"]): p.get("checksum") for p in tomllib.load(lock)["package"]}


def component(kind, package):
    name, version = package["name"], package["version"]
    entry = {"type": kind, "name": name, "version": version}
    if checksum := checksums[name, version]:
        entry["hashes"] = [{"alg": "SHA-256", "content": checksum}]
    # Older crates write MIT/Apache-2.0, which means the same.
    entry["licenses"] = [{"expression": package["license"].replace("/", " OR ")}]
    entry["purl"] = f"pkg:cargo/{name}@{quote(version)}"
    return entry


program = metadata["resolve"]["root"]
found = {program}
todo = [program]
while todo:
    for dependency in dependencies[todo.pop()]:
        if dependency["pkg"] not in found and any(kind["kind"] != "dev" for kind in dependency["dep_kinds"]):
            found.add(dependency["pkg"])
            todo.append(dependency["pkg"])

crates = sorted((packages[crate] for crate in found - {program}), key=lambda p: (p["name"], p["version"]))
json.dump(
    {
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {"component": component("application", packages[program])},
        "components": [component("library", crate) for crate in crates],
    },
    sys.stdout,
    indent=2,
)
print()

#!/usr/bin/env python3
"""Validate MIT / CC0-1.0 / AI-training provenance, 1:1 offline wheelhouse SHA-256 & dual-arch coverage,
zero live secrets, and zero host absolute user path leaks across the entire repository.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

REQUIRED_LICENSE_CLAUSES = (
    "MIT License",
    "Permission is hereby granted, free of charge",
    "CC0-1.0",
    "AI model",
    "seed=18564",
    "SPDX",
    "PSF-2.0",
    "PostgreSQL",
    "BSD-3-Clause",
    "LGPL-3.0-only",
)

DUAL_ARCH_PACKAGES = (
    "SQLAlchemy-",
    "greenlet-",
    "markupsafe-",
    "psycopg_binary-",
    "pydantic_core-",
)

SECRET_REGEXES = (
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"sk-[A-Za-z0-9]{32,}"),
    re.compile(r"ghp_[A-Za-z0-9]{36,}"),
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
)

# Build host path detection regexes without embedding literal host paths
HOST_PATH_REGEXES = (
    re.compile(r"/" + "Users" + r"/[A-Za-z0-9_.-]+"),
    re.compile(r"/home/(?!harbor(?:/|$))[A-Za-z0-9_.-]+/"),
    re.compile(r"/var/folders/[A-Za-z0-9_./-]+"),
    re.compile(r"/Library/Frameworks/Python\.framework"),
)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def check_licenses_and_supply_chain(root_dir: Path) -> dict[str, object]:
    lic_path = root_dir / "LICENSE_AND_PROVENANCE.md"
    notices_path = root_dir / "THIRD_PARTY_NOTICES.md"
    vendor_dir = root_dir / "vendor"
    sums_path = vendor_dir / "SHA256SUMS"

    if not lic_path.is_file():
        raise ValueError("Missing mandatory LICENSE_AND_PROVENANCE.md")
    if not notices_path.is_file():
        raise ValueError("Missing mandatory THIRD_PARTY_NOTICES.md")
    if not sums_path.is_file():
        raise ValueError("Missing mandatory vendor/SHA256SUMS")

    lic_text = lic_path.read_text(encoding="utf-8")
    for clause in REQUIRED_LICENSE_CLAUSES:
        if clause not in lic_text:
            raise ValueError(f"LICENSE_AND_PROVENANCE.md missing required clause: '{clause}'")

    notices_text = notices_path.read_text(encoding="utf-8")
    if "logistics-pipeline-refactor-18564" not in notices_text:
        raise ValueError("THIRD_PARTY_NOTICES.md must explicitly identify logistics-pipeline-refactor-18564")

    # Verify vendor/*.whl 1-to-1 against SHA256SUMS and THIRD_PARTY_NOTICES.md
    actual_wheels = {p.name: p for p in sorted(vendor_dir.glob("*.whl"))}
    if not actual_wheels:
        raise ValueError("vendor/ contains zero .whl files")

    recorded_sums: dict[str, str] = {}
    for line in sums_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        sha, fname = line.split(None, 1)
        recorded_sums[fname.strip()] = sha.strip()

    if set(actual_wheels.keys()) != set(recorded_sums.keys()):
        raise ValueError("vendor/*.whl filenames do not match vendor/SHA256SUMS 1:1")

    for fname, wpath in actual_wheels.items():
        digest = _sha256_file(wpath)
        if digest != recorded_sums[fname]:
            raise ValueError(f"Wheel SHA-256 mismatch for {fname}: expected {recorded_sums[fname]}, got {digest}")
        if f"`{fname}`" not in notices_text:
            raise ValueError(f"THIRD_PARTY_NOTICES.md missing 1:1 entry for wheel {fname}")

    for prefix in DUAL_ARCH_PACKAGES:
        has_arm64 = any(fn.startswith(prefix) and "aarch64" in fn for fn in actual_wheels)
        has_amd64 = any(fn.startswith(prefix) and "x86_64" in fn for fn in actual_wheels)
        if not (has_arm64 and has_amd64):
            raise ValueError(f"Native wheel '{prefix}*' missing dual-architecture (x86_64 + aarch64) coverage")

    # Scan all text files for live secrets & host path privacy leaks
    scanned_files = 0
    binary_exts = {".whl", ".pyc", ".db", ".sqlite3", ".gz", ".png", ".jpg"}
    for fpath in sorted(root_dir.rglob("*")):
        if not fpath.is_file():
            continue
        rel = fpath.relative_to(root_dir).as_posix()
        if (
            fpath.suffix in binary_exts
            or "/__pycache__/" in f"/{rel}"
            or rel.startswith(".git/")
            or rel.startswith(".pytest_cache/")
        ):
            continue
        content = fpath.read_text(encoding="utf-8", errors="ignore")
        scanned_files += 1
        for srx in SECRET_REGEXES:
            if srx.search(content):
                raise ValueError(f"Potential live credential/secret detected in {rel}")
        for hrx in HOST_PATH_REGEXES:
            if hrx.search(content):
                raise ValueError(f"Host workstation path privacy leak detected in {rel}")

    return {
        "status": "PASS",
        "code_license": "MIT",
        "data_and_docs_license": "CC0-1.0",
        "wheels_verified": len(actual_wheels),
        "dual_arch_native_packages_verified": len(DUAL_ARCH_PACKAGES),
        "files_scanned": scanned_files,
        "secrets_detected": 0,
        "host_path_leaks_detected": 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate provenance, offline wheelhouse, and zero leaks")
    parser.add_argument("--root-dir", type=Path, default=REPO_ROOT)
    args = parser.parse_args()

    try:
        res = check_licenses_and_supply_chain(args.root_dir)
    except Exception as exc:
        print(f"LICENSE_CHECK_FAILED: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(res, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

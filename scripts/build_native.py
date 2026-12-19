#!/usr/bin/env python3
"""Build the optional Rust native extension (`dagster_docker_swarm._native`).

Produces `src/dagster_docker_swarm/_native.abi3.so` (Unix) or `_native.pyd` (Windows)
targeting the CPython Limited API (`abi3-py310`), compatible with Python 3.10+.

Usage:
    python scripts/build_native.py [--offline]
"""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RUST_DIR = ROOT / "rust"
PKG_DIR = ROOT / "src" / "dagster_docker_swarm"


def _select_cargo_cmd() -> list[str]:
    """Use rustup toolchain >= 1.85 if available, otherwise default cargo."""
    if shutil.which("rustup"):
        res = subprocess.run(
            ["rustup", "toolchain", "list"],
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode == 0:
            toolchains = [line.split()[0] for line in res.stdout.splitlines() if line.strip()]
            # Prefer explicit 1.85+ numeric toolchain if default is older
            for tc in toolchains:
                if tc[0].isdigit():
                    parts = tc.split("-")[0].split(".")
                    if len(parts) >= 2 and (int(parts[0]), int(parts[1])) >= (1, 85):
                        return ["cargo", f"+{tc}"]
    return ["cargo"]


def build(*, offline: bool = False) -> Path:
    cmd = _select_cargo_cmd() + ["build", "--release", "--manifest-path", str(RUST_DIR / "Cargo.toml")]
    if offline:
        cmd.append("--offline")

    env = os.environ.copy()
    env.setdefault("PYO3_PYTHON", sys.executable)

    print(f"Running: {' '.join(cmd)}")
    subprocess.run(cmd, env=env, cwd=str(RUST_DIR), check=True)

    release_dir = RUST_DIR / "target" / "release"
    system = platform.system()
    if system == "Darwin":
        src = release_dir / "lib_native.dylib"
        dst = PKG_DIR / "_native.abi3.so"
    elif system == "Windows":
        src = release_dir / "_native.dll"
        dst = PKG_DIR / "_native.pyd"
    else:
        src = release_dir / "lib_native.so"
        dst = PKG_DIR / "_native.abi3.so"

    if not src.exists():
        raise FileNotFoundError(f"Compiled native library not found at {src}")

    shutil.copy2(src, dst)
    print(f"Installed native extension: {dst} ({dst.stat().st_size:,} bytes)")
    return dst


if __name__ == "__main__":
    build(offline="--offline" in sys.argv)

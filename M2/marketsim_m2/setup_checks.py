"""T0 setup checks: the environment is the one requirements.txt pins, and the raw zone is untouched.

Notebook 00 shows these checks and tests/test_setup.py asserts them, so both run the same code.
"""
import re
import sys
from importlib import metadata

import pandas as pd

from marketsim_m2 import config

PYTHON = (3, 11)  # decision M2-T0-5
PIN = re.compile(r"(?P<name>[A-Za-z0-9_.-]+)(\[[^\]]*\])?==(?P<version>\S+)")


def pinned_versions(requirements=config.M2_DIR / "requirements.txt") -> dict:
    """Package name -> pinned version, from requirements.txt. Every package line must use ==."""
    pins = {}
    for line in requirements.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        match = PIN.fullmatch(line)
        assert match, f"requirements.txt line is not pinned with ==: {line!r}"
        pins[match["name"]] = match["version"]
    return pins


def check_versions() -> pd.DataFrame:
    """One row per pinned package: the version asked for, the one installed, and whether they match."""
    rows = []
    for name, pinned in pinned_versions().items():
        try:
            installed = metadata.version(name)
        except metadata.PackageNotFoundError:
            installed = None
        rows.append({"package": name, "pinned": pinned, "installed": installed, "ok": installed == pinned})
    return pd.DataFrame(rows)


def python_ok() -> bool:
    """True when this is the Python version M2 is pinned to."""
    return sys.version_info[:2] == PYTHON


def check_raw_files() -> pd.DataFrame:
    """M1's own checksum check, run on the raw zone M2 reads: one row per file in SHA256SUMS."""
    from marketsim.cleaning import check_raw_files as m1_check_raw_files

    return m1_check_raw_files(config.RAW_DIR)

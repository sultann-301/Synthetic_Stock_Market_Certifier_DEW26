"""Where everything is, in one place.

Every path is built from this file's own location, so the code finds its files from any current
folder: a notebook in M2/notebooks, a terminal in M2, and later a Docker container. Change a
location here once instead of in every module. T1 adds the addresses of PostgreSQL, Kafka and
Spark.
"""
import os
import sys
from pathlib import Path

M2_DIR = Path(__file__).resolve().parents[1]  # config.py -> marketsim_m2 -> M2
REPO_ROOT = M2_DIR.parent

# Milestone 1, reused and never edited (decisions M2-T0-1 and M2-T0-2). The two environment
# variables let the Docker image (T24) point at its own copy of M1; on a laptop they are unset.
M1_DIR = Path(os.environ.get("MARKETSIM_M1_DIR", REPO_ROOT / "M1"))
RAW_DIR = Path(os.environ.get("MARKETSIM_RAW_DIR", M1_DIR / "data" / "raw"))
M1_OUTPUT_DIR = M1_DIR / "output"

# Milestone 2's own folders.
DATA_DIR = M2_DIR / "data"  # large tables the pipeline rebuilds; git ignores this folder
OUTPUT_DIR = M2_DIR / "output"  # small results that are committed
DOCS_DIR = M2_DIR / "docs"

# The nine files of marketsim-pack-v1 (Dataset Description, section 1).
RAW_FILES = (
    "symbols.csv",
    "symbol_history.csv",
    "exchange_calendar.csv",
    "sim_runs.json",
    "bars_1m.parquet",
    "vendor_daily.csv",
    "events.json",
    "stream_bars.json",
    "regime_labels.csv",
)


def add_m1_to_path() -> None:
    """Let `import marketsim` find M1's cleaning module where it lives, without copying it.

    Python imports a package only from a folder on its search list, sys.path. M1's package sits
    in M1/, so that folder is added. It goes at the end, so nothing of M2's is ever shadowed.
    """
    m1 = str(M1_DIR)
    if m1 not in sys.path:
        sys.path.append(m1)

"""Where everything is, in one place.

Every path is built from this file's own location, so the code finds its files from any current
folder: a notebook in M2/notebooks, a terminal in M2, and later a Docker container. Change a
location here once instead of in every module.

The service addresses (T1) are the laptop's view of the stack in docker-compose.yml. A setting is
taken from, in order: a real environment variable, M2/.env (the same file docker compose reads),
then the default below, which matches .env.example.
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


def _read_env_file(path: Path) -> dict:
    """KEY=VALUE lines of M2/.env, if the file exists (comments and blank lines skipped)."""
    if not path.is_file():
        return {}
    settings = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            settings[key.strip()] = value.strip()
    return settings


_ENV_FILE = _read_env_file(M2_DIR / ".env")


def setting(name: str, default: str) -> str:
    """A setting from the environment, else from M2/.env, else the default (as in .env.example)."""
    return os.environ.get(name, _ENV_FILE.get(name, default))


# --- T1: the services of docker-compose.yml -------------------------------------------------
# Each address depends on who connects. From the laptop: 127.0.0.1 and the published ports
# (never localhost, which tries IPv6 first on Windows and can stall). From a container inside the
# stack (the Docker image of T24): the service names, set through the MARKETSIM_* variables.
POSTGRES_USER = setting("POSTGRES_USER", "marketsim")
POSTGRES_PASSWORD = setting("POSTGRES_PASSWORD", "marketsim")  # a local development default
POSTGRES_DB = setting("POSTGRES_DB", "marketsim")
POSTGRES_URL = setting(
    "MARKETSIM_POSTGRES_URL",
    f"postgresql+psycopg://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@127.0.0.1:{setting('POSTGRES_PORT', '5435')}/{POSTGRES_DB}",
)
KAFKA_BOOTSTRAP = setting("MARKETSIM_KAFKA_BOOTSTRAP", f"127.0.0.1:{setting('KAFKA_PORT', '9094')}")
SPARK_REMOTE = setting("MARKETSIM_SPARK_REMOTE", f"sc://127.0.0.1:{setting('SPARK_CONNECT_PORT', '15003')}")
# T16: the Spark UI's REST API, where Spark reports what each query really did (its final plan, rows and bytes
# shuffled). On the same host as Spark Connect: spark:4040 inside the stack, 127.0.0.1:4041 from the laptop.
SPARK_UI_URL = setting(
    "MARKETSIM_SPARK_UI",
    "http://spark:4040" if SPARK_REMOTE.startswith("sc://spark:") else f"http://127.0.0.1:{setting('SPARK_UI_PORT', '4041')}",
)

# Spark runs inside its container, so whatever starts a Spark job, Spark itself reaches PostgreSQL
# and the data folder by their names inside the stack, never through the laptop's ports.
SPARK_JDBC_URL = f"jdbc:postgresql://postgres:5432/{POSTGRES_DB}"
SPARK_JDBC_PROPERTIES = {"user": POSTGRES_USER, "password": POSTGRES_PASSWORD, "driver": "org.postgresql.Driver"}
SPARK_DATA_DIR = "/opt/m2/data"  # M2/data, mounted read-only into the Spark container

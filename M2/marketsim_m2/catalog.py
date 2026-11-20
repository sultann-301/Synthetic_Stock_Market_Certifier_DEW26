"""T6: the source-file catalogue. One row per source file, so the warehouse can point back at exactly
what it was built from (brief, task 3).

Each row holds the file's name (what warehouse rows carry in source_file), its path, format, size,
SHA-256 content hash, whether that hash is the one delivered in SHA256SUMS, its own count of records,
per-type metadata read from its header or footer (Lab 6), and when this exact content was first
catalogued. The files stay where they are; the catalogue only describes them.

Idempotent (decision M2-T6-6): a file whose hash has not changed keeps its row, ingestion time
included, so running twice changes nothing. The real pack's catalogue is committed as
output/source_catalog.csv, which is also where the first ingestion times are remembered.
"""
import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from marketsim_m2 import config
from marketsim_m2.contracts import ContractHalt

CATALOG_COLUMNS = ["source_file", "path", "format", "size_bytes", "sha256", "matches_delivery",
                   "row_count", "row_unit", "details", "ingested_at_utc"]
CHUNK_BYTES = 1 << 20  # 1 MB at a time, as in Lab 6: a file never has to fit in memory
COMMITTED = config.OUTPUT_DIR / "source_catalog.csv"


class CatalogHalt(ContractHalt):
    """A source file differs from what was delivered, or a warehouse row points at no catalogued file."""


def sha256(path: Path, chunk: int = CHUNK_BYTES) -> str:
    """The SHA-256 hex digest of the file's bytes, read in chunks."""
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(chunk), b""):
            digest.update(block)
    return digest.hexdigest()


def delivered_hashes(raw_dir: Path) -> dict:
    """File name -> SHA-256, from the SHA256SUMS delivered with the pack (empty when there is none)."""
    sums = Path(raw_dir) / "SHA256SUMS"
    if not sums.is_file():
        return {}
    pairs = (line.split(maxsplit=1) for line in sums.read_text(encoding="utf-8").splitlines() if line.strip())
    return {name.strip().lstrip("*"): digest for digest, name in pairs}


# --- what each format counts as one record, and what its header or footer says ------------------

def csv_facts(path: Path) -> tuple:
    """Data rows (the header and blank lines excluded, as the door counts them) and the header's columns."""
    with open(path, newline="", encoding="utf-8") as source:
        rows = csv.reader(source)
        header = next(rows, [])
        count = sum(1 for fields in rows if fields)
    return count, "data rows", {"columns": header, "delimiter": ","}


def json_facts(path: Path) -> tuple:
    """Array elements, or the elements of the one list an object holds (events.json), and the top-level shape."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, list):
        kinds = {}
        for element in data:
            kind = type(element).__name__.replace("dict", "object").replace("str", "string")
            kinds[kind] = kinds.get(kind, 0) + 1
        return len(data), "array elements", {"top_level": "array", "element_types": dict(sorted(kinds.items()))}
    lists = {key: value for key, value in data.items() if isinstance(value, list)}
    if len(lists) == 1:
        (key, records), = lists.items()
        return len(records), f"elements of its {key} list", {"top_level": "object", "keys": list(data), "records_in": key}
    return 1, "object", {"top_level": "object", "keys": list(data)}


def parquet_facts(path: Path) -> tuple:
    """Rows, columns, types, row groups and compression, all from the footer: no data is read."""
    meta = pq.read_metadata(path)
    schema = meta.schema.to_arrow_schema()
    first = meta.row_group(0).column(0) if meta.num_row_groups else None
    return meta.num_rows, "rows (from the Parquet footer)", {
        "columns": {field.name: str(field.type) for field in schema},
        "row_groups": meta.num_row_groups,
        "compression": first.compression.lower() if first else None,
        "created_by": meta.created_by,
    }


FACTS = {".csv": ("csv", csv_facts), ".json": ("json", json_facts), ".parquet": ("parquet", parquet_facts)}


# --- the catalogue -------------------------------------------------------------------------------

def describe(path: Path, delivered: dict) -> dict:
    """One file's catalogue row, without its ingestion time."""
    path = Path(path)
    file_format, facts = FACTS[path.suffix.lower()]
    digest = sha256(path)
    count, unit, details = facts(path)
    try:
        shown = path.resolve().relative_to(config.REPO_ROOT.resolve()).as_posix()
    except ValueError:
        shown = path.as_posix()
    return {
        "source_file": path.name, "path": shown, "format": file_format, "size_bytes": path.stat().st_size,
        "sha256": digest, "matches_delivery": (digest == delivered[path.name]) if path.name in delivered else None,
        "row_count": count, "row_unit": unit, "details": json.dumps(details, ensure_ascii=False),
    }


def read_catalog(path: Path = COMMITTED) -> pd.DataFrame | None:
    """A catalogue saved earlier (the committed one by default), or None when there is none yet."""
    if not Path(path).is_file():
        return None
    return pd.read_csv(path, dtype={"sha256": "string", "details": "string"}, keep_default_na=False)


def build_catalog(raw_dir: Path = config.RAW_DIR, previous: pd.DataFrame | None = None, now: str | None = None,
                  names=config.RAW_FILES, require_all: bool = False) -> pd.DataFrame:
    """One row per source file found in raw_dir, in the pack's order.

    A file whose (name, hash) is already in `previous` keeps that row's ingestion time; any other
    file is stamped `now` (the current UTC time by default). A file listed in SHA256SUMS whose hash
    differs, or a missing file when require_all is set, stops the run.
    """
    raw_dir = Path(raw_dir)
    delivered = delivered_hashes(raw_dir)
    missing = [name for name in names if not (raw_dir / name).is_file()]
    if require_all and missing:
        raise CatalogHalt(f"source files missing from {raw_dir.name}: {', '.join(missing)}")
    rows = [describe(raw_dir / name, delivered) for name in names if name not in missing]
    changed = [row["source_file"] for row in rows if row["matches_delivery"] is False]
    if changed:
        raise CatalogHalt(f"raw files differ from SHA256SUMS: {', '.join(changed)}")

    stamp = now or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    first_seen = {}
    if previous is not None and len(previous):
        first_seen = {(row.source_file, row.sha256): row.ingested_at_utc for row in previous.itertuples()}
    for row in rows:
        row["ingested_at_utc"] = first_seen.get((row["source_file"], row["sha256"]), stamp)
    return pd.DataFrame(rows, columns=CATALOG_COLUMNS)


def write_catalog(catalog: pd.DataFrame, path: Path = COMMITTED) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    catalog.to_csv(path, index=False, lineterminator="\n")


# --- pointing back --------------------------------------------------------------------------------

def check_points_back(catalog: pd.DataFrame, tables: dict) -> pd.DataFrame:
    """Every source_file value of every table names a catalogued file; returns the counts per (table, file).

    This is the rule T7 makes a foreign key in PostgreSQL: a warehouse row always points at a file of
    the catalogue.
    """
    known = set(catalog["source_file"])
    rows, unknown = [], []
    for name, frame in tables.items():
        if "source_file" not in frame:
            continue
        for source_file, count in frame["source_file"].value_counts().sort_index().items():
            rows.append({"table": name, "source_file": source_file, "rows": int(count)})
            if source_file not in known:
                unknown.append(f"{name}: {source_file}")
    if unknown:
        raise CatalogHalt(f"rows point at files the catalogue does not hold: {', '.join(unknown)}")
    return pd.DataFrame(rows)


def check_counts(catalog: pd.DataFrame, door_results: list) -> None:
    """The door and the catalogue counted each batch file's records separately; the counts must agree."""
    counted = catalog.set_index("source_file")["row_count"]
    different = [f"{result.source_file}: door {result.records:,}, catalogue {counted[result.source_file]:,}"
                 for result in door_results
                 if result.source_file in counted.index and counted[result.source_file] != result.records]
    if different:
        raise CatalogHalt(f"the door and the catalogue counted different numbers of records: {'; '.join(different)}")

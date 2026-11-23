# Storage benchmark: the bars as CSV and as partitioned Parquet (T11)

Evidence note (T25): the narrative and tables below retain the original 21 November experiment.
T24 regenerated the linked CSV and plans on 23 November on macOS/Docker; current timings differ
from that original Windows/shared-folder measurement. Use the CSV for the latest measurements
and the [workflow verification](../README.md#t24-verification) for their execution context.

M2 brief, task 2: "Write the curated bar table as partitioned Parquet, benchmark against CSV, query it directly
from DuckDB, and report size, query time, and what your partition key did to file count."

The table is the 4,240,455 curated bars, written by [`marketsim_m2/storage.py`](../marketsim_m2/storage.py) in
six layouts and timed by DuckDB 1.5.6. The numbers below are from 21 November 2026; the full table, with write
times, is [`output/storage_benchmark.csv`](../output/storage_benchmark.csv), and DuckDB's plans of the one-run
query are in [`docs/evidence/storage_plans.txt`](evidence/storage_plans.txt). To measure again:

```sh
docker compose exec workbench python -m marketsim_m2.storage --benchmark
```

## How it was measured

- **The same rows in every layout.** Every layout holds the canonical bar's 20 columns with the warehouse's
  types (a local time as New York wall clock, instants in UTC, dates as dates, microsecond timestamps so Spark
  can read them). Read back, each gives the same row count and the same fingerprint (the sum of every row's
  hash) as the curated table, and every query gives the same answer on every layout.
- **Sorted inside.** Every file is sorted by run, security and time, so each row group (a block of about
  122,880 rows with the minimum and maximum of each column in its footer) covers a narrow range of securities.
- **Partitioned layouts** use Hive's folder names (`run_id=RUN-2025B/trading_month=2025-03/data_0.parquet`),
  one file per folder, the folder's key left out of the file; `read_parquet(..., hive_partitioning = true)`
  turns the names back into columns.
- **Four queries**, each written as a user of that layout would write it (where the folders hold the month, the
  March query names it too):

  | Query | What it asks | Can skip folders in |
  |---|---|---|
  | Q1 one run | daily open, high, low, close and volume of every security in RUN-2025B | by run, by run and month, by run and day |
  | Q2 one month | bars and volume per run and security in March | by run and month, by run and day |
  | Q3 one ticker | daily range of DALN (SEC004) in every run | none: only the sorting inside files helps |
  | Q4 full scan | bars and volume per run and security, everything | none |

- **Timing**: the median of 5 runs, after one warm-up run that is not counted.
- **Two disks.** `M2/data` is the Windows folder shared into Docker, where Spark reads the lake; every file and
  folder operation there crosses from Linux into Windows. The same benchmark was repeated on the container's own
  Linux disk (`/tmp`) to separate what the layout costs from what the shared folder costs.

## Results

On the shared folder (`M2/data`), where Spark reads:

| Layout | Files | Size | Q1 one run | Q2 one month | Q3 one ticker | Q4 full scan | Files read by Q1 |
|---|---|---|---|---|---|---|---|
| CSV, one file | 1 | 902.6 MB | 6.63 s | 6.60 s | 6.56 s | 6.68 s | (all of it) |
| Parquet, one file, snappy | 1 | 181.7 MB | 0.39 s | 0.11 s | 0.07 s | 0.11 s | 1 of 1 |
| Parquet, one file, zstd | 1 | 84.6 MB | 0.35 s | 0.10 s | 0.09 s | 0.10 s | 1 of 1 |
| **Parquet by run, zstd** | **3** | **84.7 MB** | **0.17 s** | 0.17 s | 0.10 s | 0.16 s | **1 of 3** |
| Parquet by run and month, zstd | 18 | 84.8 MB | 0.40 s | 0.30 s | 0.56 s | 0.39 s | 6 of 18 |
| Parquet by run and day, zstd | 369 | 82.1 MB | 5.66 s | 4.85 s | 7.12 s | 5.66 s | 123 of 369 |

On the container's own disk (`/tmp`):

| Layout | Files | Q1 one run | Q2 one month | Q3 one ticker | Q4 full scan |
|---|---|---|---|---|---|
| CSV, one file | 1 | 0.59 s | 0.45 s | 0.49 s | 0.44 s |
| Parquet, one file, snappy | 1 | 0.041 s | 0.013 s | 0.011 s | 0.026 s |
| Parquet, one file, zstd | 1 | 0.037 s | 0.013 s | 0.013 s | 0.026 s |
| Parquet by run, zstd | 3 | 0.041 s | 0.018 s | 0.016 s | 0.037 s |
| Parquet by run and month, zstd | 18 | 0.033 s | 0.014 s | 0.014 s | 0.024 s |
| Parquet by run and day, zstd | 369 | 0.052 s | 0.025 s | 0.060 s | 0.071 s |

## What the numbers say

**Parquet against CSV.** The CSV is 902.6 MB, ten times the zstd Parquet's 84.6 MB, and every query takes the
same 6.6 s on it, whatever it asks: CSV is text, so DuckDB must read and parse every line of every column.
Parquet reads only the columns a query names (column pruning), skips the row groups whose minimum and maximum
rule them out (row-group pruning; Q3 reads DALN's blocks only), and stores numbers as numbers. On the shared
folder the one-file and by-run layouts are 19 to 89 times faster; on the Linux disk, 14 to 45 times (the day
folders, the slowest Parquet, still 6 times).

**zstd against snappy.** The same file in less than half the space (84.6 MB against 181.7 MB), and as fast:
the bars are mostly repeated text and slowly changing numbers, which zstd compresses much better. Every
partitioned layout uses zstd.

**What the partition key did to the file count, and what that cost.** The key decides the number of files:
3 by run, 18 by run and month, 369 by run and day. Folders let a query skip whole files: DuckDB's plan for Q1
shows it scanning 1 of 3 files by run and 6 of 18 by run and month, and on the shared folder by run Q1 is twice
as fast as on the single file. But each file also costs an open, a footer to read and a folder to list, and a finer key gives more
of them while the table stays 85 MB. On the shared folder, where every file operation crosses into Windows, that
cost swamps the saving: by run and month every query is slower than by run, and the 369 files by day make every
query as slow as the CSV (5 to 7 s), even Q1, which reads only 123 of them. On the Linux disk the same 369 files
cost 0.05 s instead of 5 s: the cost of a file is small there, and run and month ties with run. The day folders
are still the slowest on both disks.

**The choice: partition by run** (decision M2-T11-6). It is the fastest layout for one-run queries, close to the
fastest for everything else, and the best of the partitioned layouts on the disk Spark reads from. Run is also
how Phase 4 works: each run is certified on its own, and Spark reads one task per file. At 85 MB, a finer key
only adds small files. The pipeline's `parquet` stage writes this layout to `data/lake/canonical_bars/`
(`/opt/m2/data/lake/canonical_bars/` for Spark), and checks that it holds exactly the curated rows.

## Two things learned on the way

- **CSV cannot tell an empty text from a missing value.** Most bars have empty `quality_flags` (`''`); written
  as CSV, they came back as missing, and the CSV's fingerprint differed. The column is now written quoted (`""`)
  and read with `allow_quoted_nulls = false`. Parquet keeps the two apart by itself.
- **DuckDB's `PARTITION_BY` did not keep the order.** Written with `PARTITION_BY`, the files were sorted only in
  pieces (even with one thread), and past 100 open files DuckDB started new files, 1,098 for 369 folders. Each
  folder is therefore written with its own `COPY`, which keeps every file sorted, one file per folder, and the
  same files on every rerun.

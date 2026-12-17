# Runtime report: Kloud Kart promotion history

Every figure in this report comes from a run inside the provided containers
with their pinned limits. Each section names the evidence file its numbers come
from, so a reviewer can check them without rerunning anything.

## Measurement template

The brief refers to shared templates in `Resources/templates.md`; that file
was not among the resources provided (only `README.md`), so every section of
this report uses the same headings:

| Heading | What it records |
|---|---|
| Question | What the measurement is meant to settle |
| Setup | Machine, container limits, dataset, software |
| Method | Exactly what was run, and how it was measured |
| Results | The measured numbers, with their evidence file |
| Why | The cause, backed by evidence rather than assertion |
| What it means | The consequence for Nana, Adwoa or the pipeline |
| Caveats | What the measurement does not show |

## 1. The Pandas baseline on the analyst's laptop

### Question

Where and why does Adwoa's report script (`analyst_promo_report.py`) fail,
what is its peak memory, and what is the largest volume it survives?

### Setup

| Item | Value |
|---|---|
| Host | Docker Desktop on Windows (WSL 2), 15.3 GiB and 8 CPUs available to Docker |
| "Laptop" container | Compose service `pandas`: 2 GiB memory, no swap, 2 CPUs |
| Image | `quay.io/jupyter/pyspark-notebook:2026-07-13` (Python 3.13.14) |
| Script under test | `analyst_promo_report.py`, unmodified, mounted read-only |
| Datasets | Cohort `cohort_1` at scales 0.005, 0.01, 0.02 (`dev`), 0.025, 0.03, 0.04, 0.05 and 1.0 (`history`) |

Row counts for each dataset come from `evidence/source_exports_audit/<dataset>_totals_by_source.csv`.

### Method

Each dataset was run once in a fresh container with
`benchmarks/laptop_probe.sh`. `dev` and `history` were run twice to
check repeatability. The wrapper overrides only the container's start command
so that it can measure the run; the memory and CPU limits and the read-only
mounts are those of the Compose service. It records:

- the exit code (137 means the kernel killed the process);
- the container's peak memory from the kernel counter `memory.peak`;
- the kernel's `oom_kill` count from `memory.events`;
- memory use once per second (`<dataset>_memory_timeline.csv`);
- the last line the script printed before it ended.

Command, from the repository root in PowerShell:

```powershell
docker compose --profile baseline run --rm --entrypoint bash pandas /home/jovyan/work/benchmarks/laptop_probe.sh <dataset>
```

### Results

Source: `evidence/pandas_baseline/runs.csv`.

| Dataset | Share of history | Event rows | Order lines | Outcome | Time (s) | Peak memory (MiB) |
|---|---:|---:|---:|---|---:|---:|
| scale_0.005 | 0.5% | 538,132 | 26,569 | completed | 28.3 | 553.7 |
| scale_0.01 | 1% | 1,074,825 | 53,288 | completed | 32.8 | 818.9 |
| dev | 2% | 2,165,073 | 106,023 | completed (2 of 2 runs) | 33.2 to 36.0 | 1,477.2 to 1,483.7 |
| **scale_0.025** | **2.5%** | **2,701,380** | **133,211** | **completed: largest that survives** | **42.2** | **1,745.6** |
| scale_0.03 | 3% | 3,236,230 | 159,680 | killed: out of memory | 43.2 | 2,048.0 (limit) |
| scale_0.04 | 4% | 4,318,092 | 212,713 | killed: out of memory | 47.2 | 2,048.0 (limit) |
| scale_0.05 | 5% | 5,396,923 | 265,662 | killed: out of memory | 46.4 | 2,048.0 (limit) |
| history | 100% | 107,923,388 | 5,310,290 | killed: out of memory (2 of 2 runs) | 22.1 to 33.9 | 2,048.0 (limit) |

Every killed run ended with exit code 137 and `oom_kill = 1`. Every killed run
printed the same last line, `reading N files from .../clickstream`: none of
them reached the order files or started a calculation.

**The largest volume the script survives is 2.5% of the history** (2.70 million
event rows, about 18 days at average daily volume), peaking at 85% of the 2 GiB limit. It fails
from 3% upward.

**The results repeat.** The two `dev` runs peaked within 0.4% of each other,
and both full-history runs were killed at the same step.

### Why

1. **It fails while loading, before any analysis.** The script reads every
   Parquet file into its own DataFrame, keeps them all in a list, and only
   then joins them into one table (`load_folder`, lines 28-32). Every failed
   run died inside this step, as its last printed line shows.
2. **Memory grows in a straight line with the data, about 31 times its size
   on disk.** A least-squares line through the four fully completed datasets
   (the two `dev` runs averaged) gives:

   | Input: event rows | Input: peak memory (MiB) |
   |---:|---:|
   | 538,132 | 553.7 |
   | 1,074,825 | 818.9 |
   | 2,165,073 | 1,480.5 |
   | 2,701,380 | 1,745.6 |

   Result: peak memory = **238.8 MiB fixed + 589.6 bytes per event row**,
   R² = 0.998. On disk the full history holds about 19 bytes per row
   (2,078 MiB for 113.2 million rows), so loading expands the data about 31
   times. The line predicts 2,059 MiB at scale 0.03, just over the 2,048 MiB
   limit, and scale 0.03 is the first that was killed.
3. **The small files cost time on their own.** Even the 0.5% copy, with half a
   million rows, takes 28 seconds, because the script opens about 9,200 files
   one by one. That cost does not shrink with the data.

### What it means

- The laptop cannot run this report on more than about 18 days of history
  at average daily volume, however long it is given.
- Extrapolating the fitted line (an estimate, not a measurement), the script
  as written would need about **59.5 GiB** of memory for today's two-year
  history and about **178 GiB** at triple the volume. A bigger laptop does not
  fix a design that loads everything into memory at once.
- That does not by itself prove a cluster is needed. The fair comparison is a
  single-machine tool that processes data without holding it all in memory,
  tested in section 5.

### Caveats

- Projections beyond 2.5% assume memory keeps growing in a straight line. The
  four completed runs fit a line closely, but no run above 2.5% completed, so
  the line could not be checked there.
- The script was also not checked for correct answers here. A completed run is
  not a correct report; its logic is reviewed in `data_findings.md`.
- Peak memory is for the whole container, which includes the small measuring
  loop (a shell and `awk` once per second, a few MiB).

## 2. The Spark pipeline on the full history

### Question

How long does a full rebuild of the curated lake take, against the target of
under 20 minutes, and where does the time go?

### Setup

| Item | Value |
|---|---|
| Container | Compose service `spark`: 6 GiB memory, 4 CPUs (`cpu.max` 400000 100000, checked) |
| Spark | 4.1.2 in local mode (driver and executors in one JVM), Iceberg 1.11.0 |
| Driver memory | 3 GiB (`--driver-memory 3g`). The 4 GiB in `spark-defaults.conf` left too little room for Python and off-heap memory: a profiling run at 4 GiB was killed by the kernel (`evidence/data_profile/history_run_attempt2_oom.log`) |
| Dataset | `history`, cohort `cohort_1`, scale 1.0: 113,233,678 raw rows in 9,255 files (2.16 GB) |
| Spark settings | Defaults (adaptive query execution on, 200 shuffle partitions), except where a change below says otherwise; both measured off and on in section 6 |

### Method

The whole pipeline was run once per configuration:

```powershell
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --all --dataset history
```

- Step times come from the pipeline's own run log (table
  `lake.kloudkart.pipeline_runs`, and the job log in `evidence/pipeline_runs/`).
- Stage-level figures come from Spark's event log, read through the history
  server's REST API (`/api/v1/applications/<id>/stages`), saved as CSV in
  `evidence/tuning/`. `task_minutes` is the CPU time all tasks of a stage
  spent; stages can overlap, so their wall-clock seconds do not add up.
- Every run must pass the pipeline's reconciliation checks (rows in = rows
  written + rows quarantined), and a tuned run must produce the same events
  table as the untuned one: same row count and same checksum over every
  column of every row (`xxhash64`), compared by Iceberg time travel.

### Results: untuned (run `20261213T090347Z-14cd5a`)

Evidence: `evidence/pipeline_runs/history_rebuild_1_untuned.log`,
`evidence/tuning/history_untuned_stages.csv`.

| Step | Seconds | Share |
|---|---|---|
| contract and reference tables | 17 | 1% |
| **events** | **1,997** | **92%** |
| order_lines | 81 | 4% |
| finance_corrections | 20 | 1% |
| promo_performance | 43 | 2% |
| **Total** | **2,181 (36.4 min)** | target: under 1,200 |

All reconciliation checks passed: 107,923,388 events in = 107,493,893 kept +
429,495 duplicates quarantined; 5,310,290 order lines in = 5,089,479 kept +
220,811 superseded; 1,891 corrections in = 1,884 applied + 7 quarantined.

### Why: the events step, stage by stage

| Stages | What they do | Task-minutes | Data moved |
|---|---|---|---|
| 26, 28, 45 | Shuffle all 108 million full event rows to join them with the list of repeated ids (45 repeats it for the quarantine) | 48 | 7.4–7.5 GB written each |
| 32 | Read those shuffles back for the join | 33 | 16.5 GB read |
| 37 | Write the table: one task per month sorts its rows | 18 | 8.4 GB read, 7.7 GB spilled to disk |
| 27, 46 | Find the repeated ids (done twice) | 14 | 0.8 GB written each |
| 49 | Write 429,495 quarantine rows | 5 | 8.2 GB read |
| 23 | List the 9,199 platform files, one task per file | 0 (121 s of wall time) | none |

Of about 120 task-minutes, roughly 85 go on moving whole rows to a join that
only needs a list of about 430,000 ids. Spark cannot know in advance that the
list is small, so it shuffles both sides of the join.

### Tuning steps, before and after

Each step was one change (or one pair of changes aimed at the same cost),
measured on a full rebuild of the history. Every run passed every
reconciliation check, and after each change the events table was compared with
the untuned one: same 107,493,893 rows and the same checksum over every column
of every row (`evidence/tuning/events_fingerprint_*.txt`).

| Run | Change | events step | Full rebuild | Evidence |
|---|---|---|---|---|
| 1 | None (untuned) | 1,997 s | 2,181 s (36.4 min) | `history_untuned_stages.csv` |
| 2 | Broadcast the list of repeated ids; list the 9,199 files on the driver | 1,590 s | 1,822 s (30.4 min) | `history_broadcast_stages.csv` |
| 3 | Read the raw files once into a working copy; split large months across writers | **1,078 s** | **1,273 s (21.2 min)** | `history_working_copy_stages.csv` |
| 4 | zstd for shuffle and spill, with the new month and category layout (ADR-0006) | 1,657 s | 2,000 s | `history_rebuild_4_zstd.log` |

**Run 2.** The join with the list of repeated ids no longer shuffles any event
rows: stages 26, 28 and 45 (7.4 to 7.5 GB written each) and stage 32 (16.5 GB
read) are gone from the plan, which now shows a broadcast hash join. The
9,199-task file-listing job (121 s) disappears. The events step still read the
raw files five times: once to write the table, twice to rank duplicates, once
to find repeated ids and once to check event types, at 10 to 18 task-minutes
a pass.

**Run 3.** One pass over the raw files writes a compact working copy (stage 23,
24 task-minutes); the passes that ranked duplicates fell from 18 and 16
task-minutes to 2 each. The table write went from 27 tasks to 82, the slowest
task from 79 s to 34 s and spill per task from 349 MB to 84 MB (median),
measured per task in `evidence/tuning/events_write_task_spread.csv` and
explained in ADR-0005.

**Run 4 is not used as evidence.** Three things changed at once: zstd, the first
full write of the new month and category layout, and the 2x data generator,
which was started by mistake in the same container for about three minutes
while the events step ran. Even steps with almost no shuffle slowed (the
corrections step from 24 s to 51 s), so the run cannot say which change cost
what. zstd was reverted, since nothing showed it helps. The new layout itself
changed no value (same row count and checksum).

### One month on its own

`rebuild --month 2026-09` on the full history, after run 3:

| Step | Seconds |
|---|---|
| contract and start-up | about 18 |
| events (5,429,284 rows) | 82 |
| order_lines (256,672 rows) | 31 |
| finance_corrections (also filled in 1,884 reasons, once) | 26 |
| promo_performance (all 74 promotions, twice: before and after corrections) | 45 |
| **Total** | **202 s**, target 180 s |

It touched only September: the other 23 months of `events` kept their files
and their layout (`evidence/pipeline_checks/stage6_month_2026-09.txt`). The
largest single cost that does not shrink with the month is `promo_performance`,
which re-measures every promotion against the whole history.

## 3. Today's volume and three times it: one machine against the alternatives

### Question

Does Kloud Kart need distributed processing, at today's volume and at three
times it? Answered with engines that were actually run (decision: ADR-0004).

### Setup

| Item | Value |
|---|---|
| Laptop | Compose service `pandas`: 2 CPUs, 2 GB, no swap (as in section 1) |
| One machine | Compose service `spark`: 4 CPUs, 6 GB, no swap (as in section 2) |
| DuckDB | 2.0.1, installed in `work/.pylib` (not committed); `benchmarks/duckdb_promo_performance.py`, the same rules as the pipeline, from the raw exports to the 74 promotion results; working tables in a database file, so it can spill to disk |
| DuckDB limits | Laptop: `memory_limit` 1,500 MB, 2 threads. One machine: 4,500 MB, 4 threads. Both leave room below the container limit for Python and the operating system |
| 1x | `history`: 107,923,388 events, 2,078 MiB |
| 2x | `history_scale2`: the generator at `--scale 2.0`, 216,001,964 events, 4.13 GB. A first attempt at `history_x2` was stopped part-way and is left untouched (the generator's output is never deleted) |
| 3x | `history` and `history_scale2` read as one: every id gets a dataset prefix so the two histories cannot collide. The product catalogue and promotion calendar are byte-identical in both (`evidence/pipeline_runs/generate_history_scale2.log`) |
| Spark at 2x | `rebuild --all --dataset history_scale2` into its own namespace `lake.kloudkart_x2` (`KK_NAMESPACE`), so the real tables were not touched |

On the laptop, DuckDB was run by `benchmarks/laptop_probe.sh`, which records
time, the container's peak memory and the kernel's out-of-memory kills. On one
machine it was run directly; its time is its own, and its memory is bounded by
its `memory_limit`. The container's peak memory includes the operating system's
file cache, so it reads at or near the limit for any job that reads gigabytes;
the kernel's kill count, and whether the run finished, are what decide.

### Results

| Engine and machine | 1x | 2x | 3x | Evidence |
|---|---|---|---|---|
| Adwoa's script, laptop | Killed by the kernel from 3% of 1x | not run | not run | section 1 |
| DuckDB, laptop | Stopped at its memory limit (3 versions) | Stopped | Stopped | `evidence/duckdb_baseline/history*_run.log`, `*_attempt1_in_memory.log` |
| DuckDB, one machine | **194 s** | **370 s** | Stopped at its memory limit | `history_6gb_run.log`, `history_scale2_6gb_run.log`, `history_3x_6gb_run.log` |
| Spark, one machine | **1,273 s** (run 3) | **3,160 s** | not run; projected about 5,200 s | section 2, `history_scale2_rebuild.log`, `tuning/history_scale2_stages.csv` |

**Same answers.** DuckDB's promotion results at 1x match Spark's
`promo_performance` exactly: 74 promotions compared on every measure, none
different (`history_6gb_vs_spark.txt`). On the development copy its output was
byte-identical through every change to the script.

**DuckDB on the laptop, three versions.** Every run stopped at DuckDB's own
limit; the kernel never had to kill it (out-of-memory kills 0).

| Version | Change | Where it stopped at 1x |
|---|---|---|
| 1 | Working tables in memory | Building the cleaned events (also at 2x and 3x) |
| 2 | Working tables in a database file; order id kept only on purchases | Building the cleaned events, after grouping all ids (42.6 s) |
| 3 | Duplicates ranked into their own small table first; joins against stored tables | Ranking the duplicate copies, after grouping all ids (34.1 s) |

DuckDB on one machine stopped at 3x at the same step: grouping 323 million
ids took 105 s, ranking their duplicate copies needed more than 4.1 GiB.

**Spark at 2x, step by step** (1x is run 3 of section 2):

| Step | 1x | 2x | Growth |
|---|---|---|---|
| events | 1,078 s | 2,811 s | 2.6x |
| order_lines | 89 s | 163 s | 1.8x |
| finance_corrections | 24 s | 35 s | 1.5x |
| promo_performance | 51 s | 56 s | 1.1x |
| daily_category (added after run 3) | | 54 s | |
| **Total** | **1,273 s** | **3,160 s** | 2.5x |

Every reconciliation held at 2x: 216,001,964 events in = 215,138,822 kept +
863,142 duplicates; 10,621,155 order lines in = 10,180,712 kept + 440,443
superseded.

**The 3x projection for Spark.** Without the daily table (which run 3 did not
have) the rebuild took 3,106 s at 2x against 1,273 s at 1x: time grows as
volume to the power log2(3,106 / 1,273) = 1.29. Three times the data then takes
3^1.29 = 4.1 times as long, about 5,200 s (87 minutes); a straight line would
say 64 minutes. This is a projection, not a measurement.

### What this shows, and its limits

- One machine with 4 CPUs and 6 GB handles today's volume with either engine;
  a 2 GB laptop cannot clean it with either script.
- Memory, not CPU, is the limit: every failure is a memory limit, and Spark's
  events step grows faster than the data because it spills more.
- DuckDB does less work: it keeps no curated history (no Iceberg tables, time
  travel, tags, quarantine or daily table). Its speed shows how much headroom
  one machine has, not a like-for-like replacement for the pipeline.
- Not measured: Spark at 3x; DuckDB's memory profile on one machine (only its
  limit); DuckDB's 2x results against Spark's 2x tables. Generating the 2x data
  took 16,061 s, most likely because the computer slept; it was not a timed
  measurement.

## 4. The final configuration against the targets

Runs 5 and 6 use the code as delivered: run 3's changes, the month and category
layout (ADR-0006), the day-by-category table, and, in run 6 only, three final
changes: each writer sorts 64 MB instead of 128 MB (ADR-0005), table settings
are rewritten only when they change, and the promotion step counts from memory
instead of re-reading its table.

### Full rebuild

| Step | Run 5 | Run 6 (final) |
|---|---|---|
| contract and reference tables | 12 s | 11 s |
| events | 1,076 s | 994 s |
| order_lines | 91 s | 82 s |
| finance_corrections | 28 s | 23 s |
| promo_performance | 47 s | 50 s |
| daily_category | 36 s | 25 s |
| **Total** | **1,307 s** | **1,201 s** |

**Target: under 20 minutes (1,200 s). Result: 1,201 s, one second over.** The
run is reproducible: the events step took 1,078 s in run 3 and 1,076 s in run
5 with the same code. Run 6's events table is identical to the untuned run's
(same 107,493,893 rows, same checksum: `tuning/events_fingerprint_untuned_vs_final.txt`),
and every reconciliation passed. From the untuned run the rebuild went from
2,181 s to 1,201 s, 45% less.

### One month

`rebuild --month 2026-09` after run 6 (`pipeline_runs/history_month_2026-09_run6code.log`):

| Step | Seconds |
|---|---|
| contract and start-up | about 20 |
| events (5,429,284 rows) | 69 |
| order_lines (256,672 rows) | 26 |
| finance_corrections | 19 |
| promo_performance | 52 |
| daily_category (150 rows) | 9 |
| **Total** | **195 s** |

**Target: under 3 minutes (180 s). Result: 195 s, 15 seconds over.**

### Why not under, and the next change

The largest cost that does not shrink with the month is `promo_performance`:
a one-month run still re-measures all 74 promotions against all two years of
events (52 s). The next change is to keep each promotion window's measures in a
table and re-measure only the windows in the reprocessed months; a month run
would then read one month of events instead of 24. It was not built for this
report: it is new logic that needs its own tests, and the remaining margins
(1 s and 15 s) did not justify building it untested. The full rebuild would
gain less, since it must measure every window anyway; its largest remaining
cost is still the events write and the one read of the 9,199 raw files.

## 5. After the drill rehearsal: the price check

The rehearsal of the changed-export drill (`runbooks/recovery.md`, section 5)
showed that an export in pesewas, with unchanged column names and types,
passed every check and multiplied net revenue by five. The pipeline now checks
every order export's prices against the catalogue before writing anything
(step `order prices`). Measured on the full history with
`rebuild --month 2026-09` (`pipeline_runs/history_month_2026-09_pricecheck.log`):

| Step | Section 4 (run-6 code) | With the price check |
|---|---|---|
| contract and start-up | about 20 | about 19 |
| order prices | - | 9 |
| events | 69 | 71 |
| order_lines | 26 | 29 |
| finance_corrections | 19 | 16 |
| promo_performance | 52 | 70 |
| daily_category | 9 | 10 |
| **Total** | **195 s** | **224 s** |

The check itself costs 9 s, and passes on all 24 order export files of the
history (every file's median price is exactly its list price,
`drills/rehearsal_11_price_ratio_history.txt`). The other 20 s are run-to-run
variation, mostly `promo_performance` (52 s and 70 s, same code); the next
change in section 4 removes most of that step from a month run. The full
rebuild was not re-measured; with the same 9 s it would take about 1,210 s.
Catching a silent change in units is worth 9 s a run.

## 6. File layout and shuffle settings, measured

### Question

Which file layout serves Nana's, Adwoa's and Module 5B's queries best (file
size and count, compression, sort order, partitioning), what does table
maintenance change, and do adaptive execution and the shuffle partition count
matter for Adwoa's questions?

### Setup

Same container and limits as section 2 (4 CPUs, 6 GiB, driver 3 GiB). One busy
month, November 2025 (4,670,547 events, with Black Friday and flash sales),
copied from `lake.kloudkart.events` into seven layouts in a throwaway namespace
`lake.layout_lab`, dropped afterwards. Every layout has the same rows and
columns; only how they are written differs.

### Method

`benchmarks/layout_and_shuffle.py`, one run, report in
`evidence/tuning/layout_and_shuffle.txt` (log `layout_and_shuffle.log`). Three
queries per layout, each the median of three runs:

| Query | Stands for |
|---|---|
| promo window | Flash sale FS2511A, two hours: Nana's promotion questions |
| day x category | Every day of the month by category: Adwoa's questions |
| last day | One day, by category: what Module 5B adds and reads |

Bytes and files scanned come from Iceberg's own scan metrics on each query's
plan (`total data file size`, `number of result data files`, `number of
skipped data files`). Spark's stage "input bytes" are not used: they do not
count what the Iceberg reader reads, and a first run showed 0.0 MB for every
Iceberg layout.

### Results

**Files, size and write time**

| Layout | Files | MB | Avg file (MB) | Write (s) |
|---|---|---|---|---|
| 1,000 small files (as delivered, before compaction) | 1,000 | 104.4 | 0.1 | 72 |
| Month, unsorted, zstd | 4 | 62.6 | 15.7 | 30 |
| **Month, sorted by time, zstd** | **4** | **62.8** | **15.7** | **27** |
| Month, sorted, snappy | 4 | 93.2 | 23.3 | 37 |
| Month, sorted, gzip | 4 | 62.7 | 15.7 | 49 |
| Day, sorted, zstd | 30 | 61.3 | 2.0 | 31 |
| **Month and category, sorted, zstd (the tables as built)** | **6** | **63.3** | **10.5** | **30** |

**Queries (seconds; MB and files scanned)**

| Layout | promo window | day x category | last day | Files skipped (promo window) |
|---|---|---|---|---|
| 1,000 small files | 8.24 s, 104.4 MB, 1,000 files | 11.53 s | 6.09 s | 0 |
| Month, unsorted | 0.64 s, 62.6 MB, 4 files | 1.83 s | 0.56 s | 0 |
| Month, sorted, zstd | 0.41 s, 62.8 MB, 4 files | 1.54 s | 0.37 s | 0 |
| Month, sorted, snappy | 1.16 s, 93.2 MB, 4 files | 2.29 s | 0.78 s | 0 |
| Month, sorted, gzip | 0.62 s, 62.7 MB, 4 files | 2.55 s | 1.22 s | 0 |
| Day, sorted | 0.28 s, **2.6 MB, 1 file** | 1.66 s, 61.3 MB, 30 files | 0.25 s, 1.6 MB | **29 of 30** |
| Month and category, sorted | 0.41 s, 63.3 MB, 6 files | 1.58 s | 0.43 s | 0 |

**Maintenance on the small-files layout**

| | Files | MB | promo window | day x category |
|---|---|---|---|---|
| Before compaction | 1,000 | 104.4 | 4.09 s | 8.04 s |
| After `rewrite_data_files` | 1 | 96.9 | 0.67 s | 2.63 s |

Expiring the pre-compaction snapshot (`expire_snapshots`, newest kept) deleted
the 1,000 replaced files from disk; until then they stay for time travel.

**Shuffle settings: Adwoa's last-90-days question on the full events table**
(223.8 MB in 33 files scanned in every row)

| Settings | Seconds | Tasks |
|---|---|---|
| Adaptive execution off, 200 shuffle partitions | 5.36 | 217 |
| **Adaptive execution on, 200 shuffle partitions (kept)** | **4.53** | **18** |
| Adaptive execution off, 8 shuffle partitions | 3.58 | 18 |
| Adaptive execution on, 8 shuffle partitions | 3.54 | 11 |

### Why

- **Small files** cost time per file, not per byte: 1,000 files of 0.1 MB took
  251 tasks and 8.2 s for the same two hours that 4 files answer in 0.4 s, and
  are 66% larger, because each file repeats its own metadata and compresses
  less. This is the shape of the raw exports (finding 11).
- **Compression:** zstd and gzip give the same size (62.7 to 62.8 MB); snappy
  is 48% larger and its queries were slower, since they read more bytes. gzip
  was the slowest to write (49 s against 27 s) and among the slowest to read.
- **Sorting** inside a file lets Parquet skip row groups by their time
  statistics: the two-hour window took 0.41 s sorted against 0.64 s unsorted,
  with the same files. It does not skip whole **files**: the month is split
  across four writers that each receive rows from the whole month (ADR-0005),
  so every file covers all of November.
- **Day partitions** are the only layout that skips files for a time window:
  29 of 30 files skipped, 2.6 MB scanned instead of 62.8 MB. The gain in time
  is small at today's size (0.28 s against 0.41 s), and it costs 30 files of
  2 MB per month (730 partitions over two years) where a month is 4 to 6 files.
- **Adaptive execution** merges the 200 near-empty shuffle partitions of a
  small aggregation into a few (217 tasks to 18), 15% faster. Setting 8
  partitions by hand was faster still, but only because today's data is small;
  that number would have to be re-tuned as volume triples, and it is global, so
  it would starve the large shuffles of the rebuild (section 2).

### What it means

- The tables keep month (and category) partitions, sorted by time, zstd,
  about 128 MB target files (ADR-0002): within a few tenths of a second of the
  best layout on every query, the fewest files, and the month is the unit that
  is reprocessed.
- **Compaction matters most.** Small files are the one layout choice that
  costs whole seconds; `maintain` compacts them (6x faster here) and expiry
  then frees the disk.
- **The trade-off we accept:** a two-hour query reads the whole month's files
  (63 MB here, about 190 MB at three times the volume) and skips inside them.
  Day partitions would cut that to 1/30 for promotion and Module 5B queries.
  If those queries become the bottleneck, Iceberg can switch new data to day
  partitions by partition evolution without rewriting history (as ADR-0006
  did for category), or a range-distributed write can give each file its own
  time range at the cost of a sort shuffle in the rebuild.
- Adwoa's day-by-category questions are answered faster still by
  `daily_category` (0.3 s for 90 days, `improvement.md`).
- Adaptive execution stays on; no shuffle partition count is hard-coded.

### Caveats

- One month, not two years: sizes and times scale with volume, but file counts
  per partition are the same for every month.
- Times under a second vary by tenths between runs; differences that small
  are not used as evidence. "MB scanned" is the size of the files opened, not
  the bytes inside them that were decoded after column and row-group skipping.


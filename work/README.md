# Kloud Kart promotion history: the work

Two years of shopper events and orders, cleaned into a curated history that
Adwoa can query, with one row per promotion measured against comparable
ordinary days. The environment (Docker, ports, volumes) is described in the
`README.md` one folder up; everything in this folder is the work built on it.

## The deliverables

| The brief asks for | Where it is |
|---|---|
| What is wrong with the exports, with evidence | `data_findings.md` (evidence in `evidence/source_exports_audit/`, `evidence/data_profile/`) |
| The pipeline and the maintenance job | `jobs/pipeline.py` (`rebuild`, `maintain`) and `jobs/kloudkart/` |
| Decisions, with alternatives and their cost if wrong | `decisions/` (index in `decisions/README.md`) |
| How fast it is, and whether a cluster is needed | `runtime_report.md` |
| One page for Nana, without tool names | `memo_to_nana.md` |
| One improvement beyond the brief | The day-by-category table `daily_category` (`jobs/kloudkart/daily.py`, described in `improvement.md`) |
| What to do when a run fails | `runbooks/recovery.md` |
| The drills | `postmortems/` |

## Rebuild everything from nothing

From the repository root, in PowerShell. Copy `.env.example` to `.env` first and
set `COHORT` and your own `JUPYTER_TOKEN`; `.env` is never committed.

```powershell
docker compose up -d
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort $COHORT --out /home/jovyan/data/history'
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --all
docker compose exec spark spark-sql -S -f /home/jovyan/work/checks/verify_lake.sql
```

Or run the whole sequence (rebuild, `checks/verify_lake.sql`, maintenance) with
one command from the repository root: `python work/run.py` (`--month 2026-09`
for one month). It runs one job at a time, in the background, saves every log in
`evidence/pipeline_runs/`, and on a failure names the runbook section to follow.

Or run the whole sequence (rebuild, `checks/verify_lake.sql`, maintenance) with
one command from the repository root: `python work/run.py` (`--month 2026-09`
for one month). It runs one job at a time, in the background, saves every log in
`evidence/pipeline_runs/`, and on a failure names the runbook section to follow.

(`$COHORT` is written without quotes: Windows PowerShell 5.1 strips the inner
double quotes of the root README's version before Docker sees them.)

Then, on a schedule:

| Job | Command (after `docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py`) |
|---|---|
| Reprocess one month | `rebuild --month 2026-09` |
| Maintenance | `maintain` |
| Test on the small copy | `rebuild --all --dataset dev` (generate `dev` with `--scale 0.02`) |

Every step logs a row to `lake.kloudkart.pipeline_runs` and stops the run if
rows in do not equal rows written plus rows quarantined. Exit codes and what to
do about each are in `runbooks/recovery.md`.

## The curated tables (catalog `lake`, namespace `kloudkart`)

| Table | One row per | Notes |
|---|---|---|
| `events` | shopper event, duplicates removed | partitioned by month and category; time in `event_ts` (UTC) |
| `order_lines` | order line, latest export | app times corrected; Finance's corrections applied, with `correction_reason` |
| `promo_performance` | promotion | window, comparable-day median, lift; tags `finance-corrections-before` / `-after` |
| `daily_category` | day and category | views to revenue, for the last-90-days questions |
| `products`, `promotions` | product, promotion | reference copies |
| `quarantine` | record set aside | with the reason it was set aside |
| `pipeline_runs` | pipeline step | the run log |

Filter on `event_ts` / `order_ts` rather than the date columns: only the time
columns let a query skip months.

## How the code is organised

| File | Does |
|---|---|
| `jobs/pipeline.py` | The command line: runs the steps, logs and reconciles them |
| `jobs/kloudkart/schemas.py` | The four export layouts, as explicit schemas |
| `jobs/kloudkart/sources.py` | Checks every export file against its layout before reading; reads with explicit schemas |
| `jobs/kloudkart/clean.py` | Duplicates, event names, prices, customer ids, the one-hour app shift, latest export |
| `jobs/kloudkart/corrections.py` | Finance's corrections: what applies, MERGE between two tags |
| `jobs/kloudkart/performance.py` | Promotion windows, comparable days, medians, lift |
| `jobs/kloudkart/daily.py` | The day-by-category table |
| `jobs/kloudkart/tables.py` | Table definitions, evolution without rewriting, month replacement |
| `jobs/kloudkart/maintenance.py` | Compaction, snapshot expiry, orphan files |
| `jobs/kloudkart/runlog.py`, `settings.py` | The run log; the Spark session |
| `jobs/check_sources.py`, `jobs/profile_sources.py`, `scripts/audit_source_exports.py` | The checks behind `data_findings.md` |
| `benchmarks/` | The single-machine measurements (Adwoa's script and DuckDB) in the 2 GB laptop container; `layout_and_shuffle.py`, the file-layout and shuffle-setting experiments |
| `checks/verify_lake.sql` | One check of the whole lake after any run |
| `checks/adwoa_last_90_days.sql` | Adwoa's 90-day question asked of the detailed tables and of `daily_category` |
| `drills/changed_export.py` | Makes an export with one column changed, for rehearsing drill 2 |
| `run.py` | Rebuild, checks and maintenance in one command, one job at a time |

## Rules this project keeps

- The generated exports are never changed, moved or deleted; everything we
  write goes to the catalog `lake` or to this folder.
- Every source is read with an explicit schema; no schema inference or merging.
- Only built-in Spark functions on events and order lines; no Python UDFs.
- No secret is written anywhere but `.env`, which Git ignores.
- One pipeline job at a time; re-running a job is always safe.
- Timings in `runtime_report.md` are taken inside the pinned containers only.

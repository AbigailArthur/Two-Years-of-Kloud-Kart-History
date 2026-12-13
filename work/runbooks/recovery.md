# Runbook: recovering the Kloud Kart curated history

For whoever gets the call. Every command runs in PowerShell from the
repository root (the folder with `docker-compose.yml`). Nothing here touches the
raw exports in `/home/jovyan/data`; they are evidence and are never changed.

**Two rules before anything else**

1. **Only one job at a time.** The catalog is a file-system catalog: two jobs
   writing at once can make one of them fail. Check that nothing is running
   (section 1) before you start, re-run or clean up anything.
2. **Re-running is safe.** Every rebuild replaces whole months and re-applies
   Finance's corrections from scratch, so running the same command again gives
   the same tables. When in doubt, re-run the command that failed.

## The commands

| Job | Command |
|---|---|
| Full rebuild | `docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --all` |
| One month | `docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --month 2026-03` |
| Maintenance | `docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py maintain` |
| Check the lake | `docker compose exec spark spark-sql -S -f /home/jovyan/work/checks/verify_lake.sql` |

Use `--driver-memory 3g`: at 4g the container runs out of memory (runtime_report.md, section 2).

| Exit code | Meaning | What to do |
|---|---|---|
| 0 | Finished; every step reconciled | Nothing |
| 1 | Unexpected error | Read the error (section 1), fix the cause, re-run |
| 3 | **Schema contract failed**: an export's columns changed | Section 5. Nothing was written |
| 4 | **Reconciliation failed**: rows in ≠ written + quarantined | Do not publish. Read the step's detail, find the lost rows |
| 5 | **Value contract failed**: an unknown event type, status or channel | Find out what the new value means, then add it to `jobs/kloudkart/clean.py` |
| 137 | Killed (out of memory, or stopped from outside) | Section 2 |

## 1. Did the run finish?

Is a job running right now?

```powershell
docker compose exec spark bash -c 'ps -eo args | grep [p]ipeline.py || echo no pipeline job running'
```

What did the last runs do? Every step writes one row to `pipeline_runs` when it
ends. A run **finished** only if its last step (`promo_performance` for a
rebuild, `maintain: pipeline_runs` for maintenance) succeeded:

```powershell
docker compose exec spark spark-sql -S -e "SELECT run_id, command, scope, count(*) AS steps_logged, sum(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_steps, max(CASE WHEN step IN ('promo_performance', 'maintain: pipeline_runs') AND status = 'succeeded' THEN 1 ELSE 0 END) AS finished, max(finished_at) AS last_step_ended FROM lake.kloudkart.pipeline_runs GROUP BY run_id, command, scope ORDER BY run_id DESC LIMIT 5" 2>$null
```

- `finished = 1`: the run completed and every step reconciled.
- `failed_steps > 0`: a step raised an error. See which, and why:

```powershell
docker compose exec spark spark-sql -S -e "SELECT step, status, rows_in, rows_written, rows_quarantined, detail FROM lake.kloudkart.pipeline_runs WHERE run_id = '<run id>' ORDER BY started_at" 2>$null
```

- `finished = 0` and no failed step: **the job was killed** (out of memory,
  container stopped, process killed). A killed step writes no row, so the run
  stops after its last completed step. The job's own log (in
  `work/evidence/pipeline_runs/` if it was started with `> ... .log`) shows the
  step it was in: the last line ending in `...`.

## 2. Recover from a failed or killed run

**What Adwoa could have seen.** Nothing half-written. An Iceberg write becomes
visible only when it commits a new snapshot, in one atomic step; a job killed
part-way through a write never commits, so every table still shows its last
complete version. Confirm it from the table's own history (use the table the
job was writing, from the log's last `...` line):

```powershell
docker compose exec spark spark-sql -S -e "SELECT committed_at, snapshot_id, operation, summary['added-records'] AS added, summary['deleted-records'] AS deleted FROM lake.kloudkart.events.snapshots ORDER BY committed_at DESC LIMIT 5" 2>$null
```

The newest snapshot is from before the kill: the killed write is not there.
What *can* be inconsistent is **between** tables: a rebuild writes events, then
order lines, then corrections, then promotions, each committed on its own. A run
killed after events but before `promo_performance` leaves new events with old
promotion figures. That is why the next step is always a full re-run.

**Recover:**

1. Check nothing is running (section 1).
2. Re-run **the same command** that was killed (full rebuild or the same month).
   It replaces whatever the killed run had already committed.
3. Check it finished (section 1: `finished = 1`) and run the lake check
   (`verify_lake.sql`): Finance's before/after figures, quarantine reasons and
   baseline depth must match the last good run.
4. Clean up what the killed run left behind (below).

**Clean up.** A killed run leaves two kinds of debris, both invisible to queries:

- **Its working copy** of raw events in scratch (our own folder, not the raw
  exports). The next successful events step replaces and deletes it; to remove
  it now:

```powershell
docker compose exec spark bash -c 'rm -rf /home/jovyan/lake/scratch/pipeline && echo scratch cleaned'
```

- **Orphan files**: data files written by the killed job that no snapshot
  refers to. Maintenance deletes them. Its normal safety margin is 72 hours, so
  that a job writing at the same time never loses its new files. After a kill,
  **with nothing else running** (check section 1 first), shorten it to clean up
  at once:

```powershell
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py maintain --orphan-hours 0
```

Each table's line in the run log shows `orphan files removed N`.

## 3. Re-run one month safely

```powershell
docker compose exec spark spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py rebuild --month 2026-03
```

It replaces exactly that month in `events`, `order_lines` and `quarantine`, and
leaves every other month untouched (check the snapshot summary: one partition
changed). It reads the month's own arrival folders plus the next month's,
because late events arrive there. Then it re-applies all of Finance's
corrections and rebuilds `promo_performance`, which is small and depends on
every month. The result is the same as a full rebuild (checked month by month
on the development data).

## 4. Roll a table back to a known-good version

Use this when a run *finished* but published wrong numbers, and you need the
last good numbers back now, before the cause is fixed.

1. Find the last good run and when it ended (section 1: `last_step_ended` of a
   run with `finished = 1` whose numbers you trust).
2. Roll every curated table back to that moment (not `pipeline_runs`: it is the
   log and keeps the history of what happened):

```powershell
$t = "2026-12-13 12:20:00"   # last_step_ended of the good run
foreach ($table in "events", "order_lines", "products", "promotions", "promo_performance", "quarantine") {
    docker compose exec spark spark-sql -S -e "CALL lake.system.rollback_to_timestamp('kloudkart.$table', TIMESTAMP '$t')" 2>$null
}
```

3. Run the lake check (`verify_lake.sql`) and compare with the good run.

Rolling back only moves each table's "current version" pointer; the newer
snapshots stay, so a rollback can itself be undone with
`CALL lake.system.set_current_snapshot('kloudkart.<table>', <snapshot id>)`.
Versions stay available for 7 days, the last 5 always, and Finance's tagged
versions for good (maintenance, `jobs/kloudkart/maintenance.py`). The tags
`finance-corrections-before` and `finance-corrections-after` do not move when a
table is rolled back.

## 5. A new export has a changed column

Every rebuild first compares each export file's column names and types with the
known layouts (`jobs/kloudkart/schemas.py`), before it reads any data. A file
that matches no layout stops the run with exit code 3 and a message naming the
file and the difference, for example:

    SCHEMA CONTRACT FAILED - nothing was read. Each file must match a layout in kloudkart/schemas.py.
      1 file(s): columns differ from orders_platform: changed type discount_ghs decimal128(12, 2) -> double
          /home/jovyan/data/history/orders/export_date=2026-10-02/part-00000.parquet

Nothing has been written. Do not edit or move the file: it is evidence.

1. Find out from whoever produces the export whether the change is intended.
2. If it is, add the new layout (or the type change) to `schemas.py`, with the
   rule for converting it in `sources.py`, and record the decision in an ADR.
3. Test on the development copy, then re-run.

If it is not intended, the run stays stopped until the export is fixed;
yesterday's tables are still complete and correct.

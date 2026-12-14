# ADR-0004: Does Kloud Kart need distributed processing?

- Status: Accepted
- Date: 2026-12-13
- Decided by: Abigail Arthur (data engineer)

## Context

Nana asked whether Kloud Kart needs to pay for a cluster, at today's volume
and at three times it. The brief requires the answer to be tested against a
single-machine alternative that was actually run.

Every engine was run from the raw exports to the same promotion results, in a
container with fixed limits, and every measurement is in `runtime_report.md`
(sections 1 to 3) with its evidence file:

| Engine and machine | 1x (today, 108 M events) | 2x | 3x |
|---|---|---|---|
| Adwoa's script, laptop (2 CPU, 2 GB) | Killed for memory from 3% of 1x upwards | (not run) | (not run) |
| DuckDB, laptop (2 CPU, 2 GB) | Stopped at its memory limit, three versions | Stopped at its memory limit | Stopped at its memory limit |
| DuckDB, one machine (4 CPU, 6 GB) | **194 s** | **370 s** | Stopped at its memory limit |
| Spark, the same machine (4 CPU, 6 GB) | **1,273 s** (21 min) | **3,160 s** (53 min) | Not run; projected about 5,200 s (87 min) |

Notes on reading the table:

- **Spark is not distributed here either.** It runs in local mode on one
  machine. The choice measured is therefore not "laptop or cluster" but how
  much one machine can do, and with which engine.
- **The two engines do different amounts of work.** DuckDB computes the 74
  promotion results and keeps nothing. Spark also writes and keeps the curated
  history: 107 million cleaned events and 5 million order lines, sorted and
  partitioned, with time travel, Finance's tags, the quarantine and the daily
  table. Both produce **identical** promotion figures: all 74 promotions, every
  measure, compared at 1x (`evidence/duckdb_baseline/history_6gb_vs_spark.txt`).
- **What runs out is memory, always at the same step.** DuckDB groups all event
  ids without trouble (13 s at 1x, 105 s at 3x) and then fails when it ranks
  the duplicate copies. Spark gets through by spilling to disk, at a price: its
  events step took 2.6 times as long for twice the data.
- **The 3x Spark figure is a projection**, not a measurement: time grew from
  1,273 s to 3,106 s (without the daily table, which 1x did not have) when the
  data doubled, so time grows as volume to the power 1.29; three times the data
  then takes 3^1.29 = 4.1 times as long. A straight line would say 64 min; the
  measured trend says 87.

## Decision

1. **No cluster today.** One machine with 4 CPUs and 6 GB rebuilds the whole
   two-year history in 20 minutes (1,201 s) and reprocesses a month in 195 s
   (`runtime_report.md`, section 4), with every check passing; with the price
   check added after the drill rehearsal, a month measured 224 s (section 5). A cluster would
   add cost and operational work for no measured need.
2. **Keep Spark, on one machine, as the pipeline's engine.** The pipeline's job
   is not only the promotion result but the curated history Adwoa and
   Module 5B depend on: MERGE between Finance's tags, time travel, schema and
   partition evolution, maintenance. That is what was built and tested here.
   DuckDB was tested as an engine for the result, and it is far faster at that,
   which is worth knowing: Adwoa can analyse the curated tables on one machine
   without Spark.
3. **At three times today's volume, grow the machine before adding machines.**
   On the same 6 GB machine, a full rebuild at 3x no longer fits: DuckDB runs
   out of memory and Spark's rebuild is projected at about an hour and a half.
   Memory is the limit in every run, so the first step is a single machine with
   more memory. A month's reprocessing grows only with one month's volume,
   and full rebuilds are rare (only when a cleaning rule changes). A cluster
   becomes worth it only if a full rebuild on one large machine cannot finish
   in the time the business allows.

## Alternatives considered

| Alternative | Why not |
|---|---|
| A cluster now | No measured need at 1x; it adds cost, set-up and a second way to fail |
| DuckDB as the pipeline engine | Faster for the result, but the curated, versioned history (MERGE between tags, time travel, partition evolution, maintenance) was built and proven on Spark; moving it would be a rebuild of the project, to save 18 minutes of a rare full rebuild |
| Adwoa's script on a bigger laptop | Its memory grows with the data at about 590 bytes per event: about 60 GB at 1x and 180 GB at 3x (`runtime_report.md`, section 1) |
| Plan for 3x on today's 6 GB machine | Measured to fail (DuckDB) or projected far over the 20-minute target (Spark) |

## Consequences

- The rebuild stays on one machine; `runbooks/recovery.md` assumes one job at
  a time on one machine.
- Volume needs watching: when the monthly run approaches its 3-minute target or
  the full rebuild its 20 minutes, it is time to add memory.
- The 3x Spark time is a projection. It should be measured before buying
  hardware for it (`KK_NAMESPACE` lets a 3x test run without touching the real
  tables).

## Cost if wrong

- **If volume grows faster than expected** and no one adds memory, the full
  rebuild runs long or fails. Every step logs its time to `pipeline_runs`, so
  the trend is visible months ahead; nothing is lost, since a failed run
  changes nothing Adwoa can see (`runbooks/recovery.md`).
- **If a cluster is needed after all**, the pipeline already runs on Spark, so
  moving it is a change of where it runs, not a rewrite.

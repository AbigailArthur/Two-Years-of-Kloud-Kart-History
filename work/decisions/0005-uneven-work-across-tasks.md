# ADR-0005: Dealing with uneven work across tasks

- Status: Accepted
- Date: 2026-12-13
- Decided by: Abigail Arthur (data engineer)

## Context

Spark finishes a stage only when its slowest task finishes. On a 4-CPU
machine, one task that holds far more work than the others keeps one core busy
while three sit idle. The history has four places where work is uneven:

| Where | Why it is uneven | Evidence |
|---|---|---|
| **Writing `events`, one month per task** | Months differ in size: order volume grew from about 2,600 to 4,000 a day over the two years, November holds Black Friday, and the two edge months hold only a few hundred late or early events | `evidence/tuning/events_write_task_spread.csv` |
| Two products carry 26% of product events | 10846 (Fashion, 14.4%) and 10043 (Phones, 11.6%) | `data_findings.md`, finding 12 |
| All 429,495 duplicate events sit in one resend file | One file of one day | `data_findings.md`, finding 7 |
| 9,199 tiny platform files beside 30 large old-storefront files | Two storefronts, two export styles | `data_findings.md`, finding 11 |

Only the first one cost time. Measured on the table-writing stage of each full
rebuild (Spark history server, task time per task):

| Run | Tasks | Median task | Slowest task | Spill per task, median / max | Run time |
|---|---|---|---|---|---|
| 1, untuned | 27 | 41 s | 79 s | 349 / 445 MB | 2,171 s |
| 2, broadcast duplicates | 28 | 64 s | 87 s | 259 / 428 MB | 1,804 s |
| 3, months split across writers | **82** | **15 s** | **34 s** | **84 / 227 MB** | 1,266 s |

With one task per month, Spark's own shuffle-partition setting (200) makes no
difference: Iceberg asks for all rows of a partition to go to one writer, so
the stage has as many tasks as there are months. Each task sorted a whole
month, did not fit in memory and spilled 350 to 450 MB to disk.

## Decision

1. **Split large months across several writers.** `events` and `order_lines`
   carry the Iceberg table property
   `write.spark.advisory-partition-size-bytes = 64 MB`
   (`tables.WRITER_SHARE_BYTES`). Spark's adaptive execution then splits a
   month bigger than that into several tasks, each writing its own sorted file,
   and still groups small months together. Months stay whole partitions; only
   the number of files per month changes. The share was first 128 MB (run 3);
   each task still spilled, 5.5 GB in total, so it was halved to 64 MB, and
   the events step fell from 1,076 s to 994 s with identical output (runs 5
   and 6, `runtime_report.md`, section 4).
2. **Broadcast the small side of every join with the big tables.** Products
   (1,200 rows), promotion windows (about 650) and the list of repeated event
   ids (about 430,000) are sent whole to every task (`clean.py`,
   `performance.py`). The 108 million events are never shuffled by product, so
   the two dominant products cannot pile up in one task.
3. **Rank duplicates only among repeated ids.** The one resend file's 429,495
   copies are ranked inside a set of about 860,000 rows, not among 108 million
   (ADR-0003).
4. **Leave file packing to Spark.** Reading packs many tiny files into one task
   and splits large ones, so the two export styles even out on their own; the
   remaining cost of the tiny files is opening them, handled by reading them
   once (`pipeline.working_copy`, `runtime_report.md`, section 2).

## Alternatives considered

| Alternative | Why not |
|---|---|
| More shuffle partitions (`spark.sql.shuffle.partitions`) | No effect on this stage: the write asks for one writer per partition, so 200 partitions still gave 27 tasks |
| Salting: add a random key to spread a large month over several tasks | Does by hand, with an extra column and more code, what the advisory partition size does inside Iceberg and Spark |
| No distribution at all (`write.distribution-mode = none`) | No shuffle, but each reading task writes a small file for every month it holds: hundreds of files of a few MB, the small-file problem the curated tables exist to fix (ADR-0002) |
| Shuffle joins with adaptive skew handling for the product joins | A broadcast avoids the shuffle altogether; the product table is 1,200 rows |
| Smaller monthly partitions (weeks or days) | Many more, smaller files for Adwoa and Module 5B to read, to fix a write problem (ADR-0006) |

## Consequences

- A big month is now several files of about 64 MB instead of one or two.
  Each file is still sorted by time, but the files of one month overlap in
  time, so a two-hour query reads a few more of them than before. Maintenance
  compaction (`maintain`) rewrites them into fewer, larger sorted files.

## Cost if wrong

If the split stops working (a new Spark or Iceberg version ignores the
property), the write goes back to one task per month: the full rebuild slows
by several minutes and misses the 20-minute target, with no effect on the
numbers. The run log's events time, and the stage's task count in the history
server, show it at once.

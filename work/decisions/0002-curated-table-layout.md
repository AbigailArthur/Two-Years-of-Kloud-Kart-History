# ADR-0002: Layout of the curated tables

- Status: Accepted; confirmed by the file-layout experiments
  (`runtime_report.md`, section 6), with the category partition added by
  ADR-0006
- Date: 2026-12-13 (measurements added 2026-12-17)
- Decided by: Abigail Arthur (data engineer)

## Context

The curated history replaces about 9,250 raw export files with Apache Iceberg
tables in the catalog `lake`. How those tables are partitioned and written
decides how fast Adwoa's queries run, whether one month can be reprocessed on
its own, and how the Module 5B live pipeline can add to them.

What the tables must serve:

- **Promotion questions.** Each promotion looks at a window of two hours (or
  one day for Black Friday) and up to eight comparison days around it. Queries
  filter on time first.
- **Single-month reprocessing** in under 3 minutes, without touching other
  months, and a full rebuild in under 20 minutes.
- **Requirement changes announced for later in the project:** Adwoa's
  questions will move to the last 90 days by day and by category, and Finance
  will want a reason on every corrected line. Both must be applied to the
  existing tables without rebuilding history.
- **Module 5B**, a live pipeline that will read these tables and keep adding
  recent data.

What the data looks like (`data_findings.md`):

- 107,493,893 unique events and 5,089,479 unique order lines over 24 months;
  about 2.1 GB as delivered.
- Events arrive up to three days late and are filed by arrival date, not event
  date (finding 8).
- Two products carry 26% of product events (finding 12).
- The raw exports are 9,199 tiny files on the new platform (finding 11).

## Decision

All tables live in namespace `lake.kloudkart`, use Iceberg format version 2,
and are written only through Spark with built-in functions.

| Table | One row per | Partitioning | Sort order within files |
|---|---|---|---|
| `events` | event (`event_id`), after removing exact copies | `months(event_ts)`, then `category` (ADR-0006) | `event_ts` |
| `order_lines` | order line `(order_id, line_no)`, latest export | `months(order_ts)` (corrected time), then `category` (ADR-0006) | `order_ts` |
| `products` | product | none | none |
| `promotions` | promotion | none | none |
| `promo_performance` | promotion | none | none |
| `daily_category` | day and category (`improvement.md`) | none | none |
| `quarantine` | row that did not go forward | none | none |
| `pipeline_runs` | step of a pipeline run, per table and month | none | none |

Write settings for `events` and `order_lines`:

| Setting | Value | Why |
|---|---|---|
| Partition | month of the event or order time | Matches both the reprocessing unit and time-filtered queries; 24 partitions of a size worth reading |
| Sort order | event or order time | Each file covers a narrow time range, so a two-hour query skips files by their min/max statistics |
| Target file size | 128 MB (`write.target-file-size-bytes`) | A month of events is a few files, not thousands; Spark can still read them in parallel |
| Compression | zstd (Iceberg default) | Measured: as small as gzip and 33% smaller than snappy (62.8, 62.7 and 93.2 MB for one month), and the fastest of the three to write |
| Updates (`MERGE`, `DELETE`) | copy-on-write | Corrections touch one month; rewriting its files keeps every read simple, with no delete files to merge at query time |

Partitioning is always on the **event or order time**, never on the export
folder's arrival date, and always uses Iceberg's hidden partition transforms:
a query filters on `event_ts`, and Iceberg prunes the months itself.

`products` is also copied onto `events` and `order_lines` as `category`, so the
most common questions need no join.

Table maintenance (`pipeline.py maintain`) compacts small files, expires old
snapshots while keeping every tagged one, and removes orphan files left by
failed runs.

## Measured

`runtime_report.md` section 6 (`evidence/tuning/layout_and_shuffle.txt`), one
month written seven ways:

| Choice | Measured against | Result |
|---|---|---|
| Few large files | 1,000 files of 0.1 MB | 0.41 s against 8.24 s for a promotion window; compaction made the small-file copy 6x faster |
| zstd | snappy, gzip | Same size as gzip, 33% smaller than snappy; gzip slowest to write |
| Sorted by time | unsorted | 0.41 s against 0.64 s for a promotion window (row groups skipped inside files) |
| Month (and category) partitions | day partitions | Day partitions skip 29 of 30 files for a window (2.6 MB scanned against 63 MB) but write 30 files of 2 MB a month; times within 0.2 s |

## Alternatives considered

| Alternative | Why not chosen |
|---|---|
| Partition by day | Measured (section 6): skips 29 of 30 files for a two-hour window, but 730 partitions of 2 MB files, and within 0.2 s of the monthly layout today. Kept as the first change if window queries become the bottleneck (partition evolution, no rewrite) |
| Partition by arrival date, as exported | Wrong for every question, which asks when things happened; a month's events would be spread over two folders |
| Partition by category | Uneven (the largest categories are several times the smallest), and it does not help the time filter every query uses |
| No partitioning | Every query reads everything; reprocessing one month means rewriting the whole table |
| Hash buckets on `event_id` | Spreads work evenly but helps no real query, and makes "replace one month" impossible |
| Merge-on-read updates | Smaller writes for corrections, but every later read must merge delete files; not worth it for 1,884 corrected lines |
| Plain Parquet folders | Not allowed for what Adwoa queries; no atomic commits, time travel or schema evolution |

## Consequences

- One month can be replaced on its own with a dynamic partition overwrite, so
  single-month reprocessing touches exactly one partition per table.
- The table survives every rebuild, so its snapshot history (and time travel,
  rollback and tags) is never lost.
- Adwoa filters on `event_ts` or `order_ts`; she never needs to know the
  partition layout.
- The 90-day daily view will need partition evolution later; Iceberg supports
  this without rewriting existing data, and that change is recorded in its own
  ADR when it arrives.

## Cost if wrong

| Choice | If it is wrong | How we would notice |
|---|---|---|
| Monthly partitions | Queries over a few days read a whole month | Bytes scanned per promotion query in the layout experiments |
| Sort by time | Little file skipping for time windows: measured, it skips row groups, not files, because each of a month's files spans the whole month | Files read versus skipped in the query plan (section 6) |
| 128 MB files | Too many files (slow planning) or too few (little parallelism) | File counts and runtimes in the layout experiments |
| zstd | Slower reads than another codec | The compression comparison in `runtime_report.md` section 6 (it was not slower) |

# ADR-0006: Applying the mid-lab requirement changes without rebuilding history

- Status: Accepted (the effect of the new partitioning on Adwoa's 90-day
  queries is measured in `runtime_report.md`; this ADR is revised if it does
  not hold)
- Date: 2026-12-13
- Decided by: Abigail Arthur (data engineer)

## Context

Once the first build worked, two requirements changed (project brief):

1. **Adwoa:** most of her questions now look at the last 90 days, by day and
   by category.
2. **Finance:** every corrected order line must say why it was corrected.

Both must land on the tables that already exist, "without rebuilding two
years of history". A full rebuild takes about half an hour on the lab machine
(`runtime_report.md`, section 2), and Nana has said she does not want work
redone from scratch the first time something changes.

What the data looks like:

- A day of events is about 150,000 to 300,000 rows, roughly 5 to 10 MB
  compressed; split by five categories, 1 to 2 MB per day and category.
- A month of events is about 4.5 million rows. Split by category, that is
  files of roughly 20 MB or more.
- Finance's list holds 1,884 applicable corrections, all already applied as
  amounts (ADR-0003), with a reason on every row of the list.

## Decision

**1. Adwoa's 90 days: add `category` as a partition field, keep the months.**

`events` and `order_lines` go from `months(time)` to `months(time), category`
by Iceberg partition evolution (`ALTER TABLE ... ADD PARTITION FIELD
category`). This changes metadata only:

- files already written keep their monthly layout and are not rewritten;
- every new write (a reprocessed month, and later the Module 5B live data)
  is laid out by month and category;
- queries read both layouts together; Iceberg plans each file by its own
  layout.

The pipeline applies the change itself (`tables._evolve`): on every run it
adds any partition field in the table definition that the table does not have
yet, so a fresh environment and an evolved one end up the same.

Adwoa's queries should filter on `event_ts` / `order_ts`, not on
`event_date` / `order_date`: only the time column lets Iceberg skip months.

**2. Finance's reasons: add a column, fill it by MERGE.**

`order_lines` gets `correction_reason STRING` by schema evolution (`ALTER
TABLE ... ADD COLUMN`): existing rows read it as empty, nothing is rewritten.
The corrections step (`corrections.apply`) then:

- sets the reason together with the amount when it corrects a line, between
  the `finance-corrections-before` and `-after` tags (ADR-0003);
- for lines whose amount is already corrected but whose reason is missing
  (every line corrected before the column existed) or different, writes only
  the reason, and moves only the `after` tag. The `before` tag stays on the
  version before Finance's amounts, so the auditor's before/after figures keep
  their meaning;
- stops the run (exit code 4) if any line marked corrected has no reason.

If one line appears twice in Finance's list with the same amount but different
reasons, the latest raised row is kept and the other is quarantined as
`superseded_correction`, so the MERGE never matches two rows to one line.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Rebuild both tables with the new layout and column | Exactly what the brief rules out; half an hour of work redone, and every snapshot and tag replaced |
| Partition by day (`days(time)`) instead of month | About 1 to 2 MB per day and category: thousands of small files, the problem that makes the raw exports slow to read (finding 11). A 90-day query already reads only 3 to 4 monthly partitions, and files sorted by time let it skip most of the rest |
| Partition by day for recent data only | Two kinds of partition by age need a rule for moving data between them, with nothing gained over months plus category |
| Keep the layout; add a daily-by-category summary table | Answers Adwoa's most common question fastest, but she also asks questions the summary does not hold. Kept as a candidate for the improvement beyond the brief, not instead of the layout change |
| Keep the reasons in a separate table | Every question about corrections would need a join, and the reason could drift from the line it explains |
| Write the reasons in the same tagged MERGE as the amounts, moving both tags | Backfilling reasons would move the `before` tag onto a version that already has Finance's amounts: the auditor's before and after would show the same figures |

## Consequences

- Two partition layouts live side by side until old months are rewritten.
  Reprocessing a month, or compacting it in maintenance, moves it to the new
  layout; the last 90 days, which Adwoa queries, are the months most often
  reprocessed.
- Each month of events is now about five files instead of one or two. That is
  still well above the small-file range, and maintenance compacts within each
  category.
- `correction_reason` is empty for lines Finance never corrected, which is the
  correct reading for them.
- Time travel to a snapshot from before the change shows the old columns:
  `VERSION AS OF 'finance-corrections-before'` has no `correction_reason`.

## Cost if wrong

- **If category partitioning does not speed up Adwoa's queries**, files are
  smaller than they need to be and nothing else is lost. The measurement in
  `runtime_report.md` shows it; dropping the field again is another metadata
  change (`ALTER TABLE ... DROP PARTITION FIELD category`).
- **If a reason is missing or wrong**, Finance's audit trail is incomplete. The
  run stops on any corrected line without a reason, and `checks/verify_lake.sql`
  lists the reasons on corrected lines.

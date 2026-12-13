# ADR-0003: How duplicates and Finance's corrections are applied

- Status: Accepted
- Date: 2026-12-13
- Decided by: Abigail Arthur (data engineer)

## Context

Three sources carry rows that must not all go forward (`data_findings.md`):

- **Events sent twice.** 429,495 events appear exactly twice; every second
  copy is in one re-sent file, and no pair differs in any value (finding 7).
- **Orders exported twice.** 220,811 November 2025 order lines are in both
  the 2 December 2025 and the 5 January 2026 export; the later copy has the
  final status and no other column differs (finding 1).
- **Finance's correction list.** 1,891 rows: 1,884 valid corrections to the
  app orders of flash sale FS2603A, 2 exact duplicate rows, and 5 rows whose
  order exists in no export (finding 4).

The brief requires that Finance's corrections are applied safely, including
the awkward rows; that the numbers before and after the correction can be
shown when an auditor asks; and that every raw row is accounted for.

## Decision

### Events: one row per `event_id`

- Rows are grouped by `event_id` and one row is kept.
- The kept row is chosen deterministically: the copy that arrived first
  (earliest arrival folder, then file name). A rerun therefore always keeps
  the same copy.
- Every other copy is written to `quarantine` with reason `duplicate_event`
  and its source file.
- If two copies ever **differ** in any value (none do today), the first is
  still kept, the others are quarantined with reason
  `conflicting_duplicate_event`, and the run log counts them, so a new kind of
  problem is visible rather than silently resolved.

### Order lines: one row per `(order_id, line_no)`, the latest export

- The copy from the latest export (`export_date`, then `exported_at`) is kept,
  because it carries the most recent status.
- Earlier copies go to `quarantine` with reason `superseded_by_later_export`.

### Finance's corrections: cleaned, then merged, between two tagged snapshots

1. **Read** the CSV with its explicit schema; any line that does not fit is
   quarantined as `malformed_correction`.
2. **Remove exact duplicate rows** (2 today); quarantined as
   `duplicate_correction`.
3. **Refuse conflicting rows.** If one order line is listed with two different
   amounts (none today), neither is applied; both are quarantined as
   `conflicting_correction`, because choosing one would be a guess.
4. **Refuse rows that match nothing.** A correction whose order line is not in
   `order_lines` (5 today) is quarantined as `order_line_not_found`.
5. **Refuse impossible amounts.** A corrected discount below zero or above the
   line's value is quarantined as `invalid_correction_amount`.
6. **Tag** the current snapshot of `order_lines` as
   `finance-corrections-before`.
7. **MERGE** the remaining corrections into `order_lines`: set `discount_ghs`
   to the corrected amount, keep the exported amount in `discount_as_exported`,
   and set `corrected_by_finance` to true.
8. **Tag** the new snapshot as `finance-corrections-after`.

An auditor's question "what did these lines say before the correction?" is
then a time-travel query on the tag `finance-corrections-before`.

### Re-applied on every rebuild

The MERGE sets each corrected line to an amount; it never adds to it. Running
it again gives the same result. Corrections are therefore applied after every
full rebuild and after every reprocessed month, so reprocessing March 2026 can
never quietly undo them. Each run moves the two tags to its own snapshots and
records the snapshot ids in `pipeline_runs`.

## Alternatives considered

| Alternative | Why not chosen |
|---|---|
| Keep every row and sum all exports (the current report) | Counts Black Friday 2025 and the November 2025 flash sales twice |
| `dropDuplicates()` on the key | Keeps an arbitrary copy, so two runs can differ; and nothing records what was removed |
| Keep the first export of each order line | Throws away the final statuses the re-export was made to deliver |
| Apply corrections while loading | No snapshot without the corrections, so "before" could not be shown |
| Keep corrections in a separate table and join them at query time | Every query, by everyone, must remember the join; one forgotten join gives Finance's old numbers |
| Update in place and rely on snapshot timestamps | Works until snapshots expire; a named tag is kept by maintenance and says what it is |
| Apply the 5 unmatched refunds to the nearest order or ignore them silently | A guess in the first case, an unaccounted row in the second |

## Consequences

- `order_lines` carries `discount_ghs` (corrected), `discount_as_exported` and
  `corrected_by_finance`, so the corrected and exported figures are both always
  available.
- Every removed row has a reason in `quarantine`, so the reconciliation in
  `data_findings.md` can be rerun from the tables at any time.
- Snapshot maintenance must keep the two tagged snapshots.
- The announced requirement that every corrected line says **why** it was
  corrected is not built yet; it will be added to the existing table as a new
  column filled by a MERGE, and recorded in its own ADR.

## Cost if wrong

| Decision | If it is wrong | How we would notice |
|---|---|---|
| Keep the first-arrived event copy | Today no copies differ, so no number changes; if a future re-send carried corrected values, the older value would be kept | `conflicting_duplicate_event` count in the run log |
| Keep the latest export | If a re-export were ever worse than the original, its errors would win | Status changes between exports, as profiled in `11c` |
| Refuse unmatched and conflicting corrections | A genuine correction might wait until Finance clarifies it | The quarantine lists every refused row with its reason, for Finance to review |
| Tags moved on every rebuild | An earlier run's "before" figures would only be reachable by snapshot id | Snapshot ids of every run are kept in `pipeline_runs` |

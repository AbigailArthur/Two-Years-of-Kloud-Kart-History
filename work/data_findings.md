# Data findings: Kloud Kart two-year history

Every problem found in the exports, how it was detected, and what it would
do to Nana's promotion numbers if nobody caught it, ranked by danger to that
decision. Then the row-by-row reconciliation, the things that look wrong but
are not, and what could not be verified.

All figures are for the full history of cohort `cohort_1` (1 October 2024 to
30 September 2026). Every number comes from a file in
`evidence/data_profile/history/` (named in brackets, e.g. `11a`), produced by
`jobs/profile_sources.py` reading every source through its explicit schema.
Nothing was changed in the exports to produce them.

## Summary, ranked by danger to the promotion decision

| Rank | Finding | Rows affected | What it does to the promotion numbers if uncaught |
|---:|---|---:|---|
| 1 | November 2025 orders exported twice | 220,811 order lines | Black Friday 2025 and the three November 2025 flash sales are counted twice: 15,961,969.80 GHS of Black Friday value appears twice |
| 2 | Event names changed at the storefront move | 61,768,718 events | 43 of the 74 promotions show zero views and zero cart adds |
| 3 | App order times recorded one hour late (March 2025 to April 2026) | 724,579 app orders | In 43 promotions about half of the app orders fall outside the two-hour window, and app orders from before it fall in |
| 4 | Discounts missing on one promotion's app orders (Finance's corrections) | 1,884 order lines | Revenue for flash sale FS2603A is overstated by 347,582.51 GHS |
| 5 | Returned orders counted as revenue by the current report | 158,437 order lines | Every promotion's revenue is overstated by the refunded value (3.1% of all lines are returned) |
| 6 | Order statuses frozen at each monthly export | 554,092 order lines still `pending` | Revenue of sales held in the last days of a month is unconfirmed; about 1 in 10 pending lines ends cancelled or returned |
| 7 | Three days of events sent twice | 429,495 events | No promotion window is affected, but four promotions' comparison days are inflated, understating their lift |
| 8 | Events filed by arrival date, not event date | 503,672 events in the next month's folder | A month reprocessed by folder would lose or double-count events near month ends |
| 9 | New-platform event prices in pesewas | 68,044,056 priced events | Any price taken from events is 100 times too high |
| 10 | Two customer-ID formats and two ways of writing "anonymous" | all 113.2 million rows | Per-customer figures split one customer in two (the bulk buyer appears as `100001` and `C0100001`) |
| 11 | Thousands of tiny files | 9,199 files, about 141 KB each | No wrong numbers; slow reading (see `runtime_report.md`) |
| 12 | A few products dominate the traffic | 26% of events on two products | No wrong numbers; uneven work across Spark tasks |

## Reconciliation: every raw row accounted for

| Source | Rows in the exports | Removed, and why | Rows that go forward |
|---|---:|---|---:|
| Clickstream events | 107,923,388 | 429,495 exact second copies of an event (finding 7) | **107,493,893** |
| Order lines | 5,310,290 | 220,811 first-export copies of November 2025 lines, replaced by their re-export (finding 1) | **5,089,479** |
| Finance corrections | 1,891 | 2 exact duplicate rows; 5 rows whose order does not exist, quarantined (finding 4) | **1,884** applied |
| Promotions | 74 | none | 74 |
| Products | 1,200 | none | 1,200 |

Checks that tie the figures together:

- **Events.** 107,923,388 is the row count both of the independent footer
  audit (`evidence/source_exports_audit/history_totals_by_source.csv`) and of
  Spark reading with explicit schemas (`evidence/source_checks/history_source_check.csv`).
  107,493,893 unique events is exactly the number of events the generator
  reports creating (`evidence/generator_runs/history_generation.log`), and
  429,495 is the exact row count of the one re-sent file (`01c`).
- **Order lines.** The 5,089,479 unique lines split into 4,104,608 delivered,
  554,092 pending, 272,342 cancelled and 158,437 returned (`12a`, latest export
  of each line), which add back to 5,089,479. They belong to 2,894,210 orders;
  every order has a purchase event and every purchase event has an order
  (`14a`).
- **Corrections.** 1,891 = 1,884 applied + 2 duplicates + 5 unmatched
  (`15a`, `15b`, `15c`).

The pipeline records the same reconciliation for every run, so a later run can
be checked against these numbers. **Every full-history run has matched them
exactly.** The first one (run `20261213T090347Z-14cd5a`, table
`lake.kloudkart.pipeline_runs`) logged 107,923,388 events in = 107,493,893
kept + 429,495 quarantined; 5,310,290 order lines in = 5,089,479 kept + 220,811
quarantined; 1,891 corrections in = 1,884 applied + 7 quarantined. Each later
run, after every tuning change and after the change of table layout, produced
an events table with the same row count and the same checksum over every
column of every row (`evidence/tuning/events_fingerprint_*.txt`).

## Findings in detail

### 1. November 2025 orders were exported twice

- **What:** the November 2025 orders were exported on 2 December 2025 and
  again on 5 January 2026. 220,811 order lines appear in both exports (`11a`,
  `11b`). The second export has final statuses: 31,012 lines changed status,
  mostly `pending` to `delivered` (`11c`). No other column changed.
- **How detected:** counting rows per `(order_id, line_no)` across all
  exports, and comparing the copies' columns.
- **Effect if uncaught:** any total over all exports, which is what the
  current report computes, counts these lines twice. The second copies carry
  15,961,969.80 GHS of Black Friday 2025 value, 21,442,613.45 GHS for flash
  sales FS2511A, FS2511B and FS2511C, and 275.7 M GHS for November 2025 in
  total (`11d`). Black Friday 2025 would look twice as successful as it was.
- **Handling:** keep one row per `(order_id, line_no)`, the one from the
  latest export.

### 2. Event names changed when the storefront moved platforms

- **What:** the old storefront (to 11 July 2025) records `page_view` and
  `cart_add`; the new platform (from 14 July 2025) records `view` and
  `add_to_cart`. `search`, `wishlist` and `purchase` keep their names (`02`).
- **How detected:** listing every event type per source layout.
- **Effect if uncaught:** the current report counts only `page_view` and
  `cart_add`, so it misses 54,353,439 views and 7,415,279 cart adds, 67% of
  each. Every one of the 43 promotions after the move reports zero views,
  zero cart adds and no view-to-purchase rate.
- **Handling:** map both vocabularies to one set of event types.

### 3. App order times were recorded one hour late for fourteen months

- **What:** for app orders from March 2025 to April 2026, the recorded order
  time is a median 3,624 seconds after the shopper's own purchase event. In
  every other month, and for web and WhatsApp orders in every month, the gap
  is a median 24 seconds (`14b`). 724,579 app orders are affected.
- **How detected:** joining each order to its purchase event in the
  clickstream and measuring the gap per channel and month.
- **Effect if uncaught:** in a two-hour flash sale, app orders from the
  sale's second hour are recorded after it ends, and app orders from the hour
  before it are recorded inside it. 43 promotions fall in this period. The
  shift also pushes late orders on a month's last day into the next month:
  the November 2025 export contains orders dated 1 December (`11d`).
- **Handling:** correct each affected order by one hour, identified by its own
  purchase event, keeping the exported time (ADR-0001, decision 3).

### 4. One promotion's app discounts were never recorded

- **What:** Finance's correction list has 1,891 rows (`15a`). 1,884 of them
  match order lines of flash sale FS2603A (17 March 2026), all app orders, all
  exported with a discount of 0.00; the correct discounts total 347,582.51 GHS
  (`15b`). Consistently, 1,884 flash-sale lines are the only ones carrying a
  promotion code without a discount (`13b`).
- **Awkward rows:** 2 rows are exact duplicates of another row. 5 rows, all
  with reason "customer complaint refund" and totalling 1,136.00 GHS, refer to
  order IDs (`KK-91950602` to `KK-97820888`) that exist in no export (`15c`).
- **How detected:** matching every correction to the latest exported version
  of its order line.
- **Effect if uncaught:** FS2603A's revenue is overstated by 347,582.51 GHS.
  Applied naively, the duplicates would make a merge fail or apply twice, and
  the five unknown rows would be silently ignored.
- **Handling:** remove exact duplicates, quarantine unmatched rows with their
  reason, merge the rest, and keep the before and after versions so either can
  be shown to an auditor.

### 5. Returned orders are counted as revenue by the current report

- **What:** 158,437 order lines (3.1%) are `returned` and 272,342 (5.4%)
  `cancelled` (`12a`). The current report removes cancelled lines only.
- **Effect if uncaught:** refunded money is counted as promotion revenue.
- **Handling:** both a gross and a net revenue column (ADR-0001, decision 1).

### 6. Order statuses are frozen at each monthly export

- **What:** each month's orders are exported on the 2nd of the next month. Of
  lines placed 1 to 6 days before an export, about 70% are `pending`; from 7
  days before, none are (`12b`). Only November 2025 was re-exported with final
  statuses. In total 554,092 lines (10.9%) are still `pending`.
- **What happened to pending lines when we could see it:** of the 31,012
  pending November 2025 lines, 90.7% were later delivered, 5.6% cancelled and
  3.7% returned (`11c`).
- **Effect if uncaught:** sales held in the last days of a month, about a
  dozen of the 74, carry revenue that is largely unconfirmed.
- **Handling:** pending lines are counted, and every promotion shows the share
  of its revenue that is still pending (ADR-0001, decision 2).

### 7. Three days of events were sent twice

- **What:** 429,495 event IDs appear exactly twice; in no case do the two
  copies differ (`01a`). Every second copy is in one file,
  `ingest_date=2026-02-16/part-00001-resend.parquet`, and the originals are in
  their normal daily folders (`01c`). The events are dated 9 to 13 February
  2026 (`01b`).
- **How detected:** grouping all events by `event_id`, comparing a fingerprint
  of each copy's values.
- **Effect if uncaught:** no promotion ran on those days, but they are
  comparison days for FS2601B, FS2601C, FS2602A and FS2602C, whose views and
  cart adds there would be doubled, understating those promotions' lift.
- **Handling:** keep one row per `event_id`.

### 8. Events are filed by the day they arrived, not the day they happened

- **What:** new-platform events are filed by arrival day; 87% arrive the same
  day and the latest up to 3 days later (`04a`; the longer lags are the
  re-sent copies). Old-storefront events are filed by arrival month.
  503,672 events (158,061 old, 345,611 new) sit in the following month's
  folder (`04b`).
- **Effect if uncaught:** reprocessing one month by reading its own folders
  would miss its last days' late events and pick up the previous month's.
- **Handling:** assign every event to a month by its event time; reprocessing a
  month reads the folders where its events can arrive.

### 9. New-platform event prices are in pesewas

- **What:** compared with the catalogue's list price, old-storefront event
  prices have a median ratio of 1.0; new-platform prices have a median ratio of
  100 (`05`). The column is named `price_pesewas` and holds integers.
- **Effect if uncaught:** promotion revenue comes from order lines, which are
  in cedis, so the main figures are safe; but any price taken from events (for
  example, the price shoppers saw during a sale) is 100 times too high.
- **Handling:** convert to cedis as an exact decimal.

### 10. Two customer-ID formats and two ways of writing "anonymous"

- **What:** anonymous shoppers have an empty customer ID on the old storefront
  (11,048,623 events) and `0` on the new platform (22,725,749 events) (`06`).
  Order exports from August 2025 write IDs as text (`C0100001`) instead of
  numbers (`100001`), so the same customer appears under both (`13d`).
- **Effect if uncaught:** per-customer measures, such as repeat buyers or the
  bulk buyer's share of a sale, count one customer as two, and `0` would look
  like a single very active customer.
- **Handling:** one numeric customer ID; anonymous is always empty.

### 11. Thousands of tiny files

- **What:** the new platform wrote its first three months as 96 small files per
  day: 9,199 files averaging 141 KB, against 30 old-storefront files of about
  23 MB (`evidence/source_exports_audit/history_totals_by_source.csv`).
- **Effect:** no wrong numbers; Spark spent 1.7 minutes only listing the
  9,199 files before reading any data. Measured in `runtime_report.md`.

### 12. A few products dominate the traffic

- **What:** two products carry 26% of all product events: 10846 (Fashion,
  14.4%) and 10043 (Phones, 11.6%) (`10a`). The bulk buyer orders 20 to 200
  units per line (`13d`).
- **Effect:** no wrong numbers; work grouped by product is uneven across Spark
  tasks (see the ADR on uneven work).

## Looks wrong but is not

| What looks wrong | Why it is fine | Evidence |
|---|---|---|
| Old-storefront timestamps have no time zone; new-platform timestamps are UTC | Ghana keeps GMT all year, so local time is UTC. Outside the shift period, the order-to-purchase gap for app orders is a median 24 seconds on the old storefront (October 2024 to February 2025) and on the new platform (May to September 2026), so there is no hidden offset between the eras | `14b` |
| No traffic on 12 and 13 July 2025 | The storefront cut-over weekend. The 345 events dated then all belong to sessions crossing midnight: 258 began the evening before, 74 belong to a purchase just after midnight and 13 to a purchase whose click fell just before it | `03d` |
| 113 events dated 30 September 2024 and 470 dated 1 October 2026, outside the history | The same midnight-crossing sessions at the two ends of the period: 113 browsed just before an order placed after midnight, 470 began the evening before. They are kept and flagged | `03c`, `03d` |
| 11,637 order lines with a price of zero | Every one carries the promotion code `FREEGIFT`: free gifts added to flash-sale orders | `13a`, `13b` |
| 435 order lines and 1,864 events dated before their product's launch | All 435 lines are free gifts (403 distinct lines plus 32 November re-export copies); the events are the same gifts' views, cart adds and 403 purchases | `09`, `09b` |
| One customer ordering 20 to 200 units at a time | A bulk buyer (customer 100001): 37,135 lines and 4.08 million units. Real sales, reported, not removed | `13d` |
| `Lagos` among Ghanaian cities | Present consistently in both eras' events and orders; treated as cross-border customers | `08`, `13c` |
| Some event prices below the list price (at least 5% of priced events at 80% of list or less) | The storefront shows the sale price during a promotion; orders record list price plus discount | `05` |
| Searches with no product and no price | A search is not about one product | `07` |
| `app_version` empty for half the new-platform events | It is only recorded for the app; web events have none | `07`, `08` |
| No two promotions overlap; Black Friday has category `ALL` | Checked: no overlapping windows; `ALL` means the whole store | `16a`, `16b` |

## What could not be verified

- **Final outcome of 554,092 pending lines.** Only November 2025 was
  re-exported. The November pattern (90.7% delivered) is the best available
  guide, not proof for other months.
- **The five "customer complaint refund" corrections.** Their order IDs exist
  in no export. Finance must say which system they come from; until then they
  are quarantined, not applied.
- **Whether the store traded during the cut-over weekend.** The exports show
  no ordinary traffic on 12 and 13 July 2025; no document says whether the
  store was closed or data was lost. Comparison days skip that weekend either
  way.
- **The cause of the one-hour shift.** It looks like a clock or time-zone
  setting on the app's payment path. Only the platform team can confirm the
  cause; the data shows only that it stopped after April 2026.
- **Whether `Lagos` customers are real cross-border buyers** or a
  mislabelled city. Kept as recorded.

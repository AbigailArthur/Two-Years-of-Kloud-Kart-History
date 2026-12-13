# ADR-0001: How promotion performance is measured

- Status: Accepted
- Date: 2026-12-13
- Decided by: Abigail Arthur (data engineer), on the evidence in
  `evidence/data_profile/`

## Context

Nana has to set next quarter's promotion budget. Marketing says flash sales
pay for themselves; Finance says the discounts cost more than they bring in.
The promotion-performance table must settle this with numbers both
departments accept, so every rule behind those numbers has to be explicit.

Profiling the exports showed four places where the answer depends on a
business rule, not only on clean data:

1. **Which order lines count as revenue.** Adwoa's script removes cancelled
   lines but keeps returned ones, whose money is refunded.
2. **Order statuses are frozen at each monthly export.** Orders from the last
   days of a month are exported mostly as `pending`, and only November 2025
   was re-exported with final statuses
   (`12b_pending_by_days_before_export.csv`, `11c_status_change_on_reexport.csv`).
3. **App orders were recorded one hour late from March 2025 to April 2026.**
   For those orders the time between the shopper's purchase event and the
   recorded order time is about 3,600 seconds instead of under a minute; web
   and WhatsApp orders are unaffected (`14b_order_time_minus_purchase_time.csv`).
   In a two-hour flash sale this moves about half of the affected app orders
   out of the window.
4. **"Comparable ordinary days" is not defined** in the brief, and volume
   varies by weekday (Sundays carry about 23% fewer events than Saturdays), grows
   over the two years, rises in December and dips in early January
   (`03a_events_per_day.csv`).

## Decision

### 1. Revenue: two columns

All money is computed in exact decimals (`DECIMAL(12,2)`), never floats.
For each order line, line value = `quantity x unit_price_ghs - discount_ghs`.

- `gross_revenue_ghs`: lines whose status is not `cancelled`.
- `net_revenue_ghs`: lines whose status is neither `cancelled` nor `returned`.

Both appear side by side, so Marketing and Finance read the same table and see
how much returns change the picture.

### 2. Pending lines are counted, and their share is shown

Lines with status `pending` count as revenue in both columns. Each promotion
also reports `pending_revenue_share`: the share of its window revenue that
comes from lines still `pending` in the latest export. A high share warns that
the figure is not yet confirmed.

### 3. App order times are corrected by one hour, and the original is kept

An order is corrected when, and only when:

- its channel is `app`, and
- its recorded `order_ts` is between 3,000 and 4,200 seconds after the latest
  purchase event of the same order (normal gap: 5 to 60 seconds).

Identification is per order, from its own purchase event, not by a date
range: an app order recorded at 00:30 on 1 May 2026 could be a shifted order
from 30 April or a genuine order from 1 May, and only the purchase event can
tell them apart. The months found by profile `14b` (March 2025 to April 2026)
are used as a check on the result, not as the rule.

For corrected lines, `order_ts` = recorded time minus one hour. The exported
value is kept in `order_ts_as_exported`, and `order_ts_corrected` is `true`.
Nothing is lost and the correction can be reversed or audited.

### 4. Baseline: same weekday and clock window, four weeks either side

For a promotion that runs from `start` to `end`:

- Candidate days: the same weekday, 1 to 4 weeks before and 1 to 4 weeks
  after the promotion (up to eight days).
- A candidate day is skipped if any promotion window touches it, if it lies in
  the storefront cut-over weekend (12-13 July 2025), or if it falls outside
  the history (1 October 2024 to 30 September 2026).
- On each remaining day, the same clock window (`start` to `end` times) is
  measured with exactly the rules used for the promotion itself.
- The baseline is the **median** over the remaining days. The table also
  shows how many days were used, so a thin baseline is visible.
- Lift is reported both as a difference (`window - baseline`) and as a ratio
  (`window / baseline`).

For Black Friday the window is the whole day, so the baseline uses whole days.

## Alternatives considered

| Question | Alternative | Why not chosen |
|---|---|---|
| Revenue | Remove cancelled lines only (Adwoa's rule) | Counts refunded money as revenue; on its own it would favour Marketing's view |
| Revenue | Remove cancelled and returned only | Correct for Finance, but hides the difference that returns make |
| Pending | Exclude pending lines | Would make sales late in a month look weaker than they were, because of export timing rather than shopper behaviour |
| Pending | Scale pending revenue by the outcome rate seen in the November 2025 re-export | More accurate on average but rests on one month, and is harder to explain to Nana |
| Clock shift | Fix by a date range | Ambiguous for orders recorded in the hour after the range ends (see above) |
| Clock shift | Take every order's time from its purchase event | Makes orders depend on the clickstream being complete, which is a separate system |
| Clock shift | Leave as exported | About half the affected app orders fall outside their two-hour window |
| Baseline | Same weekday, four weeks before only | Volume grows over the history, so a past-only baseline flatters every promotion |
| Baseline | Every ordinary day within two weeks | Mixes weekdays and weekends, which differ by up to about 23% (profile `03a`) |
| Baseline | Mean instead of median | One unusual day (a holiday, an outage) would move the baseline |

## Consequences

- `promo_performance` carries both revenue columns, the pending share, the
  lift as a difference and a ratio, and the number of baseline days.
- The curated order lines carry `order_ts`, `order_ts_as_exported` and
  `order_ts_corrected`, so any analysis can use either time and an auditor can
  see exactly which lines changed.
- The clock correction needs each order's purchase event, so the order-line
  step depends on the event table being loaded first.
- The baseline needs up to eight comparison days per promotion; promotions
  near the start or end of the history, or near other promotions, will have
  fewer. This is shown, not hidden.

## Cost if wrong

| Decision | If it is wrong | How we would notice |
|---|---|---|
| Two revenue columns | Low risk: both views are present; the risk is readers choosing the column that suits them | The memo to Nana states which column answers her question (net) |
| Pending counted | If many pending orders were later cancelled, revenue near month ends is overstated | `pending_revenue_share` per promotion; the November 2025 re-export shows how pending lines actually ended |
| Clock correction | A wrong rule moves orders into or out of a two-hour window, changing the measured lift of every flash sale from March 2025 to April 2026 | Count of corrected orders per channel and month must match the months found in profile `14b`; no web or WhatsApp order may be corrected |
| Baseline | A biased baseline over- or under-states every lift by the same factor, which is exactly the Marketing-versus-Finance question | Number of baseline days per promotion; a check that baseline days carry no promotion; the memo states the rule in plain words |

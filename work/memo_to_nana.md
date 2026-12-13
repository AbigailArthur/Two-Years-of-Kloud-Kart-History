# What two years of promotions actually did

**To:** Nana Adjei
**From:** Abigail Arthur, data engineering
**Date:** 13 December 2026
**Covers:** every promotion from 1 October 2024 to 30 September 2026 (74 in all)

## The short answer

Every promotion brought in more money, **after its discounts**, than the same
hours on ordinary days. But more than a third of flash-sale revenue comes from
one bulk customer, and whether the promotions made a **profit** cannot be told
from the records we have.

## What the promotions did

Each promotion is compared with the same hours, on the same weekday, up to four
weeks before and after, leaving out days with another promotion. Revenue below
is what customers paid after discounts, without cancelled or returned orders.

| | Flash sales (72) | Black Friday (2) |
|---|---|---|
| Revenue in the promotion hours | 415 M GHS | 32 M GHS |
| Same hours on ordinary days | 14 M GHS | 17 M GHS |
| **Gain, after discounts** | **401 M GHS** | **15 M GHS** |
| Discounts given | 101 M GHS | 7 M GHS |
| Promotions that beat ordinary days | 72 of 72 | 2 of 2 |

A typical flash sale took about 21 times the revenue of the same two hours on
an ordinary day. Black Friday, a whole day against a busy ordinary day, took
about 1.6 times.

## One customer drives a third of it

One bulk customer, who buys 20 to 200 units at a time, placed 793 orders inside
flash-sale hours: **148 M GHS of the 415 M**, and **35 M GHS of the 101 M in
discounts**. Without that customer, flash sales still raised everyone else's
revenue by at least 253 M GHS. Whether this customer needs sale discounts to
buy, or would buy anyway at a negotiated price, is worth a conversation before
the budget is set.

## What Finance's corrections changed

One flash sale (FS2603A, March 2026) never recorded its app discounts: 1,884
order lines, 347,583 GHS. With the correction, that sale's revenue falls from
2.57 M to 2.27 M GHS. No other promotion changes. Both versions are kept and
can be shown to an auditor, and every corrected line states Finance's reason.

## Why the current report gives different numbers

The export files contain problems that change the answer if left in, among them:

- November 2025 was exported twice, so Black Friday 2025 and that month's flash
  sales were counted twice (about 276 M GHS of November orders).
- The new storefront renamed shopper actions, so 43 of the 74 promotions showed
  no views at all.
- App orders were time-stamped an hour late for fourteen months, moving sales
  out of the flash-sale hours they belong to.
- Returned orders were counted as revenue.

All of these are corrected in the figures above, and every exported record is
accounted for: kept, or set aside with the reason.

## Do you need to pay for a cluster?

**Not today.** One ordinary computer with 4 processors and 6 GB of memory
rebuilds the full two years in about 21 minutes and updates a month in about
3½, with every check passing. A second, independent calculation on the same
computer produced the same promotion figures to the last pesewa.

At **three times today's volume**, that computer runs out of memory or slows to
around an hour and a half. The cheaper answer is then a computer with more
memory, not a cluster; a cluster is only worth its cost if even a large single
computer cannot finish in the time you need. A 2 GB laptop cannot do this work
at all, which is why the current report fails.

## What we could not verify

- **Profit.** The records hold prices and discounts but not what the goods
  cost, so higher revenue does not prove higher margin. Finance's concern can
  only be settled with cost prices.
- **Sales brought forward.** We cannot tell whether customers wait for a sale
  instead of buying on another day; the comparison days are ordinary days, not
  a world without promotions.
- **Unsettled orders.** Some promotions still had most of their revenue
  pending when exported (71% for Black Friday 2024). If many of those orders
  are later cancelled or returned, their gain shrinks.

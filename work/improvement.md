# Improvement beyond the brief: a day-by-category table

## What it is

`lake.kloudkart.daily_category` holds one row per day and category, with the
shopper activity and the sales of that day:

| Columns | Meaning |
|---|---|
| `day`, `category` | The day (UTC) and the product category; searches have no product, so their row has an empty category |
| `events`, `views`, `cart_adds`, `purchases`, `searches`, `wishlists` | Shopper events, duplicates removed, one vocabulary across both storefronts |
| `order_lines`, `orders` | Order lines (latest export) and orders that were not cancelled |
| `gross_revenue_ghs`, `net_revenue_ghs`, `pending_revenue_ghs`, `discount_given_ghs` | Revenue after discounts without cancelled orders; also without returned orders; still pending; discounts given, with Finance's corrections |

Two years are about 4,400 rows (dev: 3,645). Built by `jobs/kloudkart/daily.py`
as the last step of every rebuild.

## Why it is worth it

**For Adwoa.** Most of her questions now look at the last 90 days, by day and
by category (ADR-0006). From the events table, every such question reads about
13 million events and repeats the cleaning rules in her own query. From this
table it reads about 450 rows that already apply every rule: duplicates,
renamed actions, the one-hour app shift, the November re-export, returned
orders and Finance's corrections. The same question therefore gets the same
answer whoever asks it. The time it saves is measured below.

**For Nana.** Daily trends per category, flash-sale days against ordinary
ones, become a question anyone can answer without knowing the data's problems.

**For Module 5B.** The live pipeline can add each new day to the same table,
so recent and historical figures are built by the same definitions and line
up without a reconciliation project.

## How it stays correct

- It is built from the curated `events` and `order_lines`, with the same
  definitions as `promo_performance` (ADR-0001): one source of truth, two views
  of it.
- It is rebuilt after Finance's corrections, so a correction changes it in the
  same run.
- A reprocessed month replaces only its own days, in one commit; the other
  months are untouched.
- Every run checks that the events and order lines summed into the table equal
  the rows those months hold in `events` and `order_lines`, and stops (exit
  code 4) if not. On the development data the sums matched exactly: 2,156,831
  events, 101,727 order lines, 1,615,380 views and 107,472,491.39 GHS of net
  revenue.
- `checks/verify_lake.sql` compares the table's events with the events table
  after every run.

## What it costs

- One more step per rebuild, measured below.
- A small table to keep (a few hundred kilobytes), maintained with the others.
- One more definition to keep in step: if a rule in `clean.py` changes, this
  table changes with the next rebuild, like every other curated table.

## Measured

To be completed: the same question ("views, orders and net revenue per day and
category over the last 90 days") timed against `events` / `order_lines` and
against `daily_category`, and the time the step adds to a full and a one-month
rebuild.

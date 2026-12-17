"""File-layout and shuffle-setting experiments, measured.

Part 1, file layout (ADR-0002): one busy month of the curated events is written
again in several Iceberg layouts, in a throwaway namespace (lake.layout_lab),
and the same three queries run against each:

    promo window   a flash sale's two hours        (Nana's promotion questions)
    day x category every day of the month          (Adwoa's 90-day questions)
    last day       one recent day, by category     (what Module 5B adds and reads)

Part 2, table maintenance: the many-small-files layout is compacted and its old
snapshot expired, with file counts and query times before and after.

Part 3, shuffle settings: Adwoa's real last-90-days question over the full
events table, with adaptive query execution and shuffle partitions changed one
at a time.

    spark-submit --driver-memory 3g /home/jovyan/work/benchmarks/layout_and_shuffle.py [--month 2025-11]

Reads lake.kloudkart and never writes to it. Writes its report to
evidence/tuning/layout_and_shuffle.txt and drops lake.layout_lab at the end.
Bytes and files scanned come from Iceberg's own scan metrics on the query plan
(the Spark UI's SQL tab); Spark's stage "input bytes" do not count what the
Iceberg reader reads (a first run measured 0.0 MB for every Iceberg layout).
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
import time
import urllib.request
from datetime import date

sys.path.insert(0, "/home/jovyan/work/jobs")

from kloudkart import settings  # noqa: E402

SOURCE = "lake.kloudkart.events"
LAB = "lake.layout_lab"
REPORT = settings.EVIDENCE_ROOT / "tuning" / "layout_and_shuffle.txt"
CODEC = "write.parquet.compression-codec"
SORTED = "DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts"
UNSORTED = "DISTRIBUTED BY PARTITION"

# name, partitioning, write order (None: 1,000 random writers), codec
LAYOUTS = [
    ("many_small_files", "months(event_ts)", None, "zstd"),
    ("month_unsorted", "months(event_ts)", UNSORTED, "zstd"),
    ("month_sorted_zstd", "months(event_ts)", SORTED, "zstd"),
    ("month_sorted_snappy", "months(event_ts)", SORTED, "snappy"),
    ("month_sorted_gzip", "months(event_ts)", SORTED, "gzip"),
    ("day_sorted_zstd", "days(event_ts)", SORTED, "zstd"),
    ("month_category_sorted_zstd", "months(event_ts), category", SORTED, "zstd"),
]
RUNS = 3          # each query is timed this many times; the median is reported

lines: list[str] = []


def say(text: str = "") -> None:
    print(text, flush=True)
    lines.append(text)


def table(header: list[str], rows: list[list]) -> None:
    say("| " + " | ".join(header) + " |")
    say("|" + "---|" * len(header))
    for row in rows:
        say("| " + " | ".join(str(v) for v in row) + " |")
    say()


def stage_metrics(spark) -> dict:
    """(stage, attempt) -> (input bytes, tasks), from the Spark UI's REST API."""
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    with urllib.request.urlopen(url, timeout=30) as response:
        return {(s["stageId"], s["attemptId"]): (s["inputBytes"], s["numTasks"])
                for s in json.load(response)}


UNITS = {"B": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3}
shown_names = False


def number(value: str) -> int:
    """First number in a metric's text, in bytes when it carries a unit."""
    match = re.search(r"([0-9][0-9,]*(?:\.[0-9]+)?)\s*(B|KiB|MiB|GiB)?", value.split("\n")[-1])
    if not match:
        return 0
    return int(float(match.group(1).replace(",", "")) * UNITS.get(match.group(2) or "B", 1))


def scan_metrics(spark, after_id: int) -> tuple[int, int, int]:
    """(bytes scanned, data files read, data files skipped) summed over the
    Iceberg scans of the newest query, from the Spark UI's SQL tab."""
    global shown_names
    sc = spark.sparkContext
    url = (f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql"
           "?details=true&planDescription=false&length=100000")
    with urllib.request.urlopen(url, timeout=30) as response:
        executions = [e for e in json.load(response) if e["id"] > after_id]
    scanned = files_read = skipped = 0
    for execution in executions:
        for node in execution.get("nodes", []):
            if "Scan" not in node["nodeName"]:
                continue
            metrics = {m["name"].lower(): m["value"] for m in node.get("metrics", [])}
            if not shown_names:
                print("scan metrics available:", sorted(metrics), flush=True)
                shown_names = True
            for name, value in metrics.items():
                if "file size" in name:
                    scanned += number(value)
                elif "result data files" in name:
                    files_read += number(value)
                elif "skipped data files" in name:
                    skipped += number(value)
    return scanned, files_read, skipped


def last_execution(spark) -> int:
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?length=100000"
    with urllib.request.urlopen(url, timeout=30) as response:
        return max([e["id"] for e in json.load(response)], default=-1)


def measure(spark, sql: str) -> tuple[float, int, int, int, int]:
    """Median seconds over RUNS; for the first run: bytes scanned, data files
    read and skipped (Iceberg scan metrics), and Spark tasks."""
    seconds, scan, tasks = [], (0, 0, 0), 0
    for run in range(RUNS):
        before_stages, before_sql = stage_metrics(spark), last_execution(spark)
        started = time.time()
        spark.sql(sql).collect()
        seconds.append(time.time() - started)
        if run == 0:
            time.sleep(1)          # let the UI record the last stage
            tasks = sum(t for k, (_, t) in stage_metrics(spark).items() if k not in before_stages)
            scan = scan_metrics(spark, before_sql)
    return (statistics.median(seconds), *scan, tasks)


def mb(n: int) -> str:
    return f"{n / 1024 / 1024:,.1f}"


def files(spark, name: str) -> tuple[int, int]:
    row = spark.sql(f"SELECT count(*), coalesce(sum(file_size_in_bytes), 0) FROM {name}.files").first()
    return row[0], row[1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="2025-11", help="month to copy (default: Black Friday's)")
    args = parser.parse_args()
    start = date.fromisoformat(args.month + "-01")
    end = date(start.year + (start.month == 12), start.month % 12 + 1, 1)
    spark = settings.build_session("layout-and-shuffle")

    window = spark.sql(f"""
        SELECT promo_code, starts_at, ends_at FROM lake.kloudkart.promotions
        WHERE starts_at >= DATE'{start}' AND starts_at < DATE'{end}'
        ORDER BY promo_code LIKE 'FS%' DESC, starts_at LIMIT 1""").first()
    last_day = spark.sql(f"SELECT max(to_date(event_ts)) FROM {SOURCE} "
                         f"WHERE event_ts >= DATE'{start}' AND event_ts < DATE'{end}'").first()[0]
    queries = {
        "promo window": ("SELECT event_type, count(*) FROM {t} WHERE event_ts >= TIMESTAMP'"
                         f"{window.starts_at}' AND event_ts < TIMESTAMP'{window.ends_at}' GROUP BY event_type"),
        "day x category": ("SELECT to_date(event_ts), category, event_type, count(*) FROM {t} "
                           "GROUP BY 1, 2, 3"),
        "last day": (f"SELECT category, event_type, count(*) FROM {{t}} WHERE event_ts >= DATE'{last_day}' "
                     "GROUP BY 1, 2"),
    }
    month = spark.table(SOURCE).where(f"event_ts >= DATE'{start}' AND event_ts < DATE'{end}'").cache()
    rows = month.count()

    say(f"# File layout and shuffle settings, measured ({time.strftime('%Y-%m-%d %H:%M')} UTC)")
    say()
    say(f"Spark {spark.version}, local mode in the pinned container (4 CPUs, 6 GB), driver 3 GB.")
    say(f"Month copied: {args.month} from {SOURCE}: {rows:,} events. Promotion window: "
        f"{window.promo_code}, {window.starts_at} to {window.ends_at}. Last day: {last_day}.")
    say(f"Each query: median of {RUNS} runs. MB scanned and files read or skipped: Iceberg's scan "
        "metrics on the first run's plan; tasks: Spark UI stage metrics.")
    say()

    # ---- part 1: layouts
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {LAB}")
    results = []
    for name, partitioning, order, codec in LAYOUTS:
        t = f"{LAB}.{name}"
        spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        spark.sql(f"""CREATE TABLE {t} USING iceberg PARTITIONED BY ({partitioning})
            TBLPROPERTIES ('format-version' = '2', '{CODEC}' = '{codec}',
                           'write.target-file-size-bytes' = '{128 * 1024 * 1024}',
                           'write.spark.advisory-partition-size-bytes' = '{64 * 1024 * 1024}')
            AS SELECT * FROM {SOURCE} WHERE false""")
        if order:
            spark.sql(f"ALTER TABLE {t} WRITE {order}")
            frame = month
        else:
            spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.distribution-mode' = 'none')")
            frame = month.repartition(1000)
        started = time.time()
        frame.writeTo(t).append()
        write_s = time.time() - started
        count, size = files(spark, t)
        timings = {q: measure(spark, sql.format(t=t)) for q, sql in queries.items()}
        results.append((name, write_s, count, size, timings))
        print(f"measured {name}", flush=True)

    say("## 1. File layout: one month, written seven ways")
    say()
    table(["Layout", "Write (s)", "Files", "Size (MB)", "Avg file (MB)"],
          [[n, f"{w:.0f}", f"{c:,}", mb(s), mb(s // max(c, 1))] for n, w, c, s, _ in results])
    for q in queries:
        say(f"Query: {q}")
        say()
        table(["Layout", "Seconds (median)", "MB scanned", "Files read", "Files skipped", "Tasks"],
              [[n, f"{tm[q][0]:.2f}", mb(tm[q][1]), f"{tm[q][2]:,}", f"{tm[q][3]:,}", tm[q][4]]
               for n, _, _, _, tm in results])

    # ---- part 2: maintenance on the many-small-files layout
    t = f"{LAB}.many_small_files"
    before_files = files(spark, t)
    before_q = {q: measure(spark, queries[q].format(t=t)) for q in ("promo window", "day x category")}
    rewrite = spark.sql(f"CALL lake.system.rewrite_data_files(table => 'layout_lab.many_small_files')").first()
    after_files = files(spark, t)
    after_q = {q: measure(spark, queries[q].format(t=t)) for q in before_q}
    snapshots = spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0]
    now = spark.sql("SELECT current_timestamp()").first()[0]
    expired = spark.sql("CALL lake.system.expire_snapshots(table => 'layout_lab.many_small_files', "
                        f"older_than => TIMESTAMP '{now}', retain_last => 1)").first()
    say("## 2. Table maintenance on the many-small-files layout")
    say()
    table(["", "Files", "Size (MB)", "promo window (s)", "day x category (s)"],
          [["before compaction", f"{before_files[0]:,}", mb(before_files[1]),
            f"{before_q['promo window'][0]:.2f}", f"{before_q['day x category'][0]:.2f}"],
           ["after compaction", f"{after_files[0]:,}", mb(after_files[1]),
            f"{after_q['promo window'][0]:.2f}", f"{after_q['day x category'][0]:.2f}"]])
    say(f"rewrite_data_files: {rewrite[0]:,} files rewritten into {rewrite[1]:,}.")
    say(f"expire_snapshots: {snapshots} snapshots before, keeping the newest; "
        f"{expired[0]:,} data files deleted from disk with the expired snapshot.")
    say()

    # ---- part 3: shuffle settings on Adwoa's last-90-days question
    month.unpersist()
    newest = spark.sql(f"SELECT max(event_ts) FROM {SOURCE}").first()[0]
    sql = (f"SELECT to_date(event_ts), category, event_type, count(*) FROM {SOURCE} "
           f"WHERE event_ts >= TIMESTAMP'{newest}' - INTERVAL 90 DAYS GROUP BY 1, 2, 3")
    variants = [
        ("adaptive off, 200 shuffle partitions (before)", "false", "200"),
        ("adaptive on, 200 shuffle partitions (Spark default)", "true", "200"),
        ("adaptive off, 8 shuffle partitions", "false", "8"),
        ("adaptive on, 8 shuffle partitions", "true", "8"),
    ]
    shuffle_rows = []
    for label, aqe, parts in variants:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        spark.conf.set("spark.sql.shuffle.partitions", parts)
        seconds, scanned, read, _, tasks = measure(spark, sql)
        shuffle_rows.append([label, f"{seconds:.2f}", mb(scanned), f"{read:,}", tasks])
    say("## 3. Shuffle settings: Adwoa's last-90-days question on the full events table")
    say()
    table(["Settings", "Seconds (median)", "MB scanned", "Files read", "Tasks"], shuffle_rows)

    for name, *_ in LAYOUTS:
        spark.sql(f"DROP TABLE IF EXISTS {LAB}.{name} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {LAB}")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nreport saved to {REPORT}")


if __name__ == "__main__":
    main()

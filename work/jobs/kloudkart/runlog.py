"""The run log: one row per pipeline step in the table pipeline_runs.

Answers "did last night's run finish, and what did it do?" with a query:

    SELECT step, status, rows_in, rows_written, rows_quarantined, detail
    FROM lake.kloudkart.pipeline_runs WHERE run_id = '<run id>' ORDER BY started_at

A step is logged as 'failed' (with the error) if it raises, and the error is
re-raised so the job still stops with a non-zero exit code.
"""

from __future__ import annotations

import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from kloudkart import tables


def new_run_id() -> str:
    """Sortable, unique run id, e.g. 20261213T071402Z-3f9a1c."""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def short_error(error: Exception) -> str:
    """Error type, first line and root cause; the full trace stays in the job log."""
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    causes = [line for line in lines if line.startswith("Caused by:")]
    parts = [type(error).__name__ + ": " + (lines[0] if lines else "")]
    if causes:
        parts.append(causes[-1])
    return " | ".join(parts)[:500]


class RunLog:
    def __init__(self, spark: SparkSession, run_id: str, command: str, scope: str):
        self.spark = spark
        self.run_id = run_id
        self.command = command
        self.scope = scope

    def _write(self, step: str, table_name: str | None, started: datetime, status: str,
               rows_in: int | None, rows_written: int | None,
               rows_quarantined: int | None, snapshot_id: int | None, detail: str) -> None:
        row = [(self.run_id, self.command, self.scope, step, table_name, started,
                datetime.now(timezone.utc), status, rows_in,
                rows_written, rows_quarantined, snapshot_id, detail[:2000])]
        frame = self.spark.createDataFrame(row, self.spark.table(tables.PIPELINE_RUNS).schema)
        frame.writeTo(tables.PIPELINE_RUNS).append()

    @contextmanager
    def step(self, name: str, table_name: str | None = None):
        """Time a step and log it; the body fills in the counts on `result`."""
        result = {"rows_in": None, "rows_written": None, "rows_quarantined": None,
                  "snapshot_id": None, "detail": ""}
        started = datetime.now(timezone.utc)   # time-zone aware, so stored as UTC
        clock = time.time()
        print(f"[{self.run_id}] {name} ...", flush=True)
        try:
            yield result
        except Exception as error:
            self._write(name, table_name, started, "failed", result["rows_in"],
                        result["rows_written"], result["rows_quarantined"],
                        result["snapshot_id"], short_error(error))
            print(f"[{self.run_id}] {name} FAILED after {time.time() - clock:.0f}s", flush=True)
            raise
        self._write(name, table_name, started, "succeeded", result["rows_in"],
                    result["rows_written"], result["rows_quarantined"],
                    result["snapshot_id"], result["detail"])
        counts = ", ".join(f"{k}={result[k]:,}" for k in ("rows_in", "rows_written",
                                                          "rows_quarantined")
                           if result[k] is not None)
        print(f"[{self.run_id}] {name} done in {time.time() - clock:.0f}s  {counts}", flush=True)

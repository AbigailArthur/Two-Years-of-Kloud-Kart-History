"""Paths and the Spark session shared by every Kloud Kart job.

Every path is resolved from the folder layout of the lab containers, so a job
behaves the same however it is started (spark-submit, notebook, any working
directory). Performance settings are set by each job, not here.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

DATA_ROOT = Path("/home/jovyan/data")     # generated exports: read-only evidence
WORK_ROOT = Path("/home/jovyan/work")     # our code, evidence and reports
EVIDENCE_ROOT = WORK_ROOT / "evidence"
# Throwaway working copies for experiments and profiling (plain Parquet, never
# what Adwoa queries). Lives in the lake volume, outside Git.
SCRATCH_ROOT = Path("/home/jovyan/lake/scratch")

# All timestamps are handled in UTC. Ghana keeps GMT all year (no daylight
# saving), so UTC is also Kloud Kart's local time; pinning the session stops a
# result from depending on the machine's own time zone.
SESSION_TIME_ZONE = "UTC"

# The lab image logs at INFO, which buries a job's own messages (including a
# failed schema contract) under hundreds of lines. Stages, shuffle and spill
# stay available in the Spark UI and the history server.
LOG_LEVEL = "WARN"


def dataset_path(dataset: str, data_root: Path = DATA_ROOT) -> Path:
    """Folder of one generated dataset, e.g. 'history' or 'dev'."""
    path = data_root / dataset
    if not path.is_dir():
        raise FileNotFoundError(f"dataset folder not found: {path}")
    return path


def build_session(app_name: str, extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Start (or reuse) a Spark session with the project-wide settings."""
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.sql.session.timeZone", SESSION_TIME_ZONE)
               # The console progress bar floods job logs; the Spark UI and the
               # history server keep the same information.
               .config("spark.ui.showConsoleProgress", "false")
               # Applied as the session starts, so most start-up lines are quiet too.
               .config("spark.log.level", LOG_LEVEL)
               # The clickstream is 9,199 small files read by explicit path. Above
               # this many paths Spark lists them with a cluster job of one task
               # per file (121 s on the full history); on one local disk the
               # driver lists them itself in about a second.
               .config("spark.sql.sources.parallelPartitionDiscovery.threshold", "100000"))
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(LOG_LEVEL)
    return spark

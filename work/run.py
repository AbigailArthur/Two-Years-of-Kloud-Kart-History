"""Run the Kloud Kart pipeline end to end: rebuild, check, maintain.

    python work/run.py                    # full rebuild of the two years, checks, maintenance
    python work/run.py --month 2026-09    # reprocess one month, checks, maintenance
    python work/run.py --no-maintain      # skip maintenance

Run it from the repository root, on the host (any Python 3.9+; nothing to install).
It starts each job the same way every time: one job at a time, in the background
inside the Spark container (closing this window does not kill it), with 3 GB for
the driver and its log saved in work/evidence/pipeline_runs/. It stops at the
first failure and says which section of runbooks/recovery.md to follow.

The work itself is done by jobs/pipeline.py and checks/verify_lake.sql; this
script only runs them in order.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent      # the repository root
CONTAINER_HOME = "/home/jovyan"                     # where ROOT is mounted in the container
SUBMIT = "spark-submit --driver-memory 3g /home/jovyan/work/jobs/pipeline.py"
RUNBOOK = {
    3: "schema contract failed: a raw file's columns differ (runbooks/recovery.md, section 5)",
    4: "reconciliation failed: rows in != rows written + quarantined (runbooks/recovery.md, sections 1-2)",
    5: "value contract failed: an unknown value or prices in other units (runbooks/recovery.md, section 5)",
}
KILLED = "the job was stopped from outside (runbooks/recovery.md, sections 1-2: check, re-run, clean up)"


def compose(*args: str, capture: bool = True) -> str:
    done = subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=capture,
                          text=True, encoding="utf-8", errors="replace")
    return (done.stdout or "").strip()


def start_spark() -> bool:
    """Start the Spark container; if Docker refuses, say why instead of waiting."""
    done = subprocess.run(["docker", "compose", "up", "-d", "spark"], cwd=ROOT, capture_output=True,
                          text=True, encoding="utf-8", errors="replace")
    if "spark" in compose("ps", "--status", "running", "--services").split():
        return True
    said = (done.stderr or done.stdout).strip().splitlines()[-3:]
    print("STOP: the Spark container did not start. Docker said:\n   " + "\n   ".join(said))
    print("   (a port already in use usually means another project's containers are running:"
          " stop them with 'docker compose stop' in that project's folder)")
    return False


def job_running() -> bool:
    return compose("exec", "spark", "bash", "-c", "ps -eo args | grep -c [p]ipeline.py") not in ("", "0")


def run_job(label: str, command: str, log: Path) -> int:
    """Start `command` in the container in the background and follow its log."""
    inside = f"{CONTAINER_HOME}/{log.relative_to(ROOT).as_posix()}"
    compose("exec", "-d", "spark", "bash", "-c",
            f"{command} > {inside} 2>&1; echo exit code $? >> {inside}")
    print(f"\n== {label}  (log: {log.relative_to(ROOT)})")
    shown, waited = 0, 0
    while True:
        time.sleep(10)
        waited += 10
        if not log.exists():
            if waited >= 120:
                print("   STOP: no log after 2 minutes, so the job did not start")
                return 1
            continue
        lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
        for line in lines[shown:]:
            if re.search(r" done in | FAILED|ended after|^exit code", line):
                print("   " + line)
        shown = len(lines)
        if lines and lines[-1].startswith("exit code"):
            return int(lines[-1].split()[-1])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", help="reprocess one month, e.g. 2026-09 (default: the whole history)")
    parser.add_argument("--no-maintain", action="store_true", help="skip maintenance")
    args = parser.parse_args()
    if args.month and not re.fullmatch(r"\d{4}-\d{2}", args.month):
        parser.error("--month looks like 2026-09")

    if not start_spark():
        return 1
    if job_running():
        print("STOP: a pipeline job is already running; run one at a time")
        return 1

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = ROOT / "work" / "evidence" / "pipeline_runs"
    folder.mkdir(parents=True, exist_ok=True)
    scope = f"--month {args.month}" if args.month else "--all"
    started = time.time()

    code = run_job(f"rebuild {scope}", f"{SUBMIT} rebuild {scope}",
                   folder / f"run_{stamp}_rebuild.log")
    if code != 0:
        print(f"\nSTOPPED (exit code {code}): {RUNBOOK.get(code, KILLED)}")
        return code

    print("\n== checks (checks/verify_lake.sql)")
    checks = compose("exec", "spark", "spark-sql", "-S", "-f", f"{CONTAINER_HOME}/work/checks/verify_lake.sql")
    report = folder / f"run_{stamp}_checks.txt"
    report.write_text(checks + "\n", encoding="utf-8")
    print(f"   {len(checks.splitlines())} lines saved to {report.relative_to(ROOT)}")

    if not args.no_maintain:
        code = run_job("maintain", f"{SUBMIT} maintain", folder / f"run_{stamp}_maintain.log")
        if code != 0:
            print(f"\nSTOPPED (exit code {code}): maintenance failed; the rebuilt tables are complete "
                  f"(runbooks/recovery.md, section 1)")
            return code

    print(f"\nFINISHED in {time.time() - started:,.0f} s: rebuild {scope}, checks"
          f"{'' if args.no_maintain else ', maintenance'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

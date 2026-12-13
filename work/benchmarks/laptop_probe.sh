#!/usr/bin/env bash
# Run a single-machine promotion report against one generated dataset inside
# the 2 GB / 2 CPU "laptop" container, and record how the run ends.
#
# Tools:
#   pandas  Adwoa's script, mounted read-only and run exactly as supplied
#   duckdb  benchmarks/duckdb_promo_performance.py, the single-machine
#           alternative (DuckDB from work/.pylib, see runtime_report.md)
#
# This wrapper only measures the container from the outside, using the
# kernel's own cgroup counters:
#   memory.peak    highest memory use of the container (bytes)
#   memory.events  oom_kill = times the kernel killed a process for memory
#
# Usage, from the repository root in PowerShell:
#   docker compose --profile baseline run --rm --entrypoint bash pandas /home/jovyan/work/benchmarks/laptop_probe.sh dev [pandas|duckdb]
#
# For duckdb, several datasets joined by "+" are read as one history, e.g.
# history+history_x2 for three times today's volume (see the DuckDB script).
#
# Writes to work/evidence/<tool>_baseline/:
#   runs.csv                         one row per run (appended)
#   <dataset>_run.log                the script's own output
#   <dataset>_memory_timeline.csv    memory use sampled once per second
#   <dataset>_report.csv             the report, only if the run completes

set -u

dataset="${1:?usage: laptop_probe.sh <dataset folder under /home/jovyan/data> [pandas|duckdb]}"
tool="${2:-pandas}"
data_dirs=()
IFS='+' read -r -a parts <<< "${dataset}"
for part in "${parts[@]}"; do data_dirs+=("/home/jovyan/data/${part}"); done
data_dir="${data_dirs[0]}"
if [ "${#data_dirs[@]}" -gt 1 ] && [ "${tool}" != "duckdb" ]; then
    echo "ERROR: only the duckdb tool reads several datasets as one" >&2
    exit 2
fi
case "${tool}" in
    pandas) script="/home/jovyan/baseline/analyst_promo_report.py" ;;
    duckdb) script="/home/jovyan/work/benchmarks/duckdb_promo_performance.py"
            export PYTHONPATH="/home/jovyan/work/.pylib" ;;
    *)      echo "ERROR: unknown tool '${tool}' (pandas or duckdb)" >&2; exit 2 ;;
esac
out_dir="/home/jovyan/work/evidence/${tool}_baseline"
cgroup="/sys/fs/cgroup"
sample_seconds=1

for dir in "${data_dirs[@]}"; do
    if [ ! -d "${dir}" ]; then
        echo "ERROR: dataset folder not found: ${dir}" >&2
        exit 2
    fi
done
if [ ! -f "${script}" ]; then
    echo "ERROR: script not found at ${script}" >&2
    exit 2
fi
mkdir -p "${out_dir}"

run_log="${out_dir}/${dataset}_run.log"
timeline="${out_dir}/${dataset}_memory_timeline.csv"
report="${out_dir}/${dataset}_report.csv"
runs="${out_dir}/runs.csv"
rm -f "${report}"

read_bytes() {  # print a cgroup counter in bytes, or empty if unavailable
    [ -r "${cgroup}/$1" ] && cat "${cgroup}/$1" || true
}
to_mib() {      # bytes -> MiB with one decimal, empty stays empty
    [ -n "$1" ] && [ "$1" != "max" ] && awk -v b="$1" 'BEGIN { printf "%.1f", b / 1048576 }' || true
}

# Sample memory once per second in the background while the report runs.
echo "elapsed_s,memory_mib" > "${timeline}"
start_ns=$(date +%s%N)
(
    while true; do
        now_ns=$(date +%s%N)
        elapsed=$(awk -v a="${start_ns}" -v b="${now_ns}" 'BEGIN { printf "%.1f", (b - a) / 1e9 }')
        echo "${elapsed},$(to_mib "$(read_bytes memory.current)")" >> "${timeline}"
        sleep "${sample_seconds}"
    done
) &
sampler_pid=$!

echo "running ${script} on ${data_dirs[*]}"
python "${script}" --data "${data_dirs[@]}" --out "${report}" > "${run_log}" 2>&1
exit_code=$?
end_ns=$(date +%s%N)

kill "${sampler_pid}" 2>/dev/null
wait "${sampler_pid}" 2>/dev/null

seconds=$(awk -v a="${start_ns}" -v b="${end_ns}" 'BEGIN { printf "%.1f", (b - a) / 1e9 }')
peak_mib=$(to_mib "$(read_bytes memory.peak)")
if [ -z "${peak_mib}" ]; then  # older kernels: fall back to the highest sample
    peak_mib=$(tail -n +2 "${timeline}" | cut -d, -f2 | sort -n | tail -1)
fi
limit_mib=$(to_mib "$(read_bytes memory.max)")
oom_kills=$(awk '$1 == "oom_kill" { print $2 }' "${cgroup}/memory.events" 2>/dev/null)
dataset_mib=$(du -scmL "${data_dirs[@]}" | tail -1 | cut -f1)

if [ "${exit_code}" -eq 0 ]; then
    outcome="completed"
elif [ "${exit_code}" -eq 137 ] && [ "${oom_kills:-0}" -gt 0 ]; then
    outcome="killed: out of memory"
else
    outcome="failed: exit ${exit_code}"
fi
# Last line the script printed, made safe for one CSV field.
last_line=$(grep -v '^[[:space:]]*$' "${run_log}" | tail -1 | tr -d '"\r' | cut -c1-200)

if [ ! -f "${runs}" ]; then
    echo "run_at_utc,dataset,dataset_mib,exit_code,outcome,seconds,peak_memory_mib,memory_limit_mib,oom_kills,last_output_line" > "${runs}"
fi
echo "$(date -u +%Y-%m-%dT%H:%M:%SZ),${dataset},${dataset_mib},${exit_code},${outcome},${seconds},${peak_mib},${limit_mib},${oom_kills:-},\"${last_line}\"" >> "${runs}"

echo "dataset:      ${dataset} (${dataset_mib} MiB on disk)"
echo "outcome:      ${outcome} (exit code ${exit_code})"
echo "elapsed:      ${seconds} s"
echo "peak memory:  ${peak_mib} MiB of ${limit_mib:-unknown} MiB limit"
echo "oom kills:    ${oom_kills:-unknown}"
echo "last output:  ${last_line}"
exit 0

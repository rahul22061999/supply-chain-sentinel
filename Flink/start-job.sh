#!/usr/bin/env bash
# JobManager start: run src/main.py in application mode, resuming from the newest
# completed checkpoint so order state, timers and the CDC position survive restarts.
set -euo pipefail

CHECKPOINTS=/opt/flink/state/checkpoints

# Newest checkpoint that finished writing (has _metadata), e.g. <job-id>/chk-42
latest=$(ls -td "$CHECKPOINTS"/*/chk-*/_metadata 2>/dev/null | head -n 1 || true)

restore=()
if [ -n "$latest" ]; then
    latest_dir=$(dirname "$latest")
    latest_job=$(dirname "$latest_dir")

    # Older jobs' checkpoints are never needed again: keep only the one restored from
    for job in "$CHECKPOINTS"/*/; do
        if [ "${job%/}" != "$latest_job" ]; then
            rm -rf "$job"
        fi
    done

    echo "Restoring from checkpoint $latest_dir"
    # --allowNonRestoredState: skip state of operators no longer in the job
    restore=(--fromSavepoint "$latest_dir" --allowNonRestoredState)
else
    echo "No checkpoint found, starting fresh"
fi

# Options must come before -pym (everything from -pym on is passed to the Python program)
exec "$FLINK_HOME/bin/standalone-job.sh" start-foreground \
    "${restore[@]}" -pym src.main -pyfs /opt/app

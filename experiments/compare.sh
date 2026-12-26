#!/bin/sh
# Compare two compatible, clean source directories using the same lab harness.
set -eu
usage() {
    echo "Usage: sh experiments/compare.sh active_tenants|admission OLD_DIR NEW_DIR NEW_OUTPUT_DIR" >&2
    exit 2
}
[ "$#" -eq 4 ] || usage
case "$1" in active_tenants|admission) group=$1 ;; *) usage ;; esac
lab=$(cd "$(dirname "$0")/.." && pwd -P)
mkdir -m 700 "$4"
output=$(cd "$4" && pwd -P)
for side in previous current; do
    if [ "$side" = previous ]; then source_dir=$2; else source_dir=$3; fi
    dir=$output/$side
    mkdir "$dir" "$dir/experiments"
    # Preserve the production inputs for later inspection. Never copy local fixtures.
    for folder in app receiver scripts tests sql; do
        mkdir "$dir/$folder"
        if [ "$folder" = sql ]; then ext=sql; else ext=py; fi
        cp "$source_dir/$folder/"*."$ext" "$dir/$folder/"
    done
    cp "$source_dir/requirements.txt" "$source_dir/pytest.ini" "$source_dir/compose.yaml" "$dir/"
    cp "$lab/.dockerignore" "$lab/Dockerfile" "$dir/"
    cp "$lab/experiments/"*.py "$lab/experiments/compose.yaml" "$dir/experiments/"
done

for index in 0 1 2; do
    if [ "$index" = 1 ]; then order='current previous'; else order='previous current'; fi
    for side in $order; do
        WEBHOOK_SIDE=$side WEBHOOK_TRIAL_INDEX=$index python3 "$output/$side/experiments/run.py" \
            --experiment "$group" --mode benchmark --trials 3 --seed 20261202 \
            --output "$output/pair-$index-$side"
    done
done

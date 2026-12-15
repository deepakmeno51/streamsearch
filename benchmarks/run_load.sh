#!/usr/bin/env bash
# usage: benchmarks/run_load.sh USERS DURATION LABEL     e.g. benchmarks/run_load.sh 100 2m u100_cache_on
set -euo pipefail
: "${STREAMSEARCH_API_KEY:?set STREAMSEARCH_API_KEY}"
USERS=${1:-10}; DURATION=${2:-1m}; LABEL=${3:-run}
mkdir -p benchmarks/results
locust -f benchmarks/locustfile.py --headless -u "$USERS" -r $(( USERS / 5 + 1 )) -t "$DURATION" \
  --host http://localhost:8000 --csv "benchmarks/results/$LABEL" --only-summary

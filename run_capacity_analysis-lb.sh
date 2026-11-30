#!/bin/bash
set -x

npf local --test scripts/capacity-analysis-lb.npf --cluster host=host bf=bf --single-output results-csv/capacity-analysis-lb.csv --graph-filename results-graphs/capacity-analysis-lb --result-path results-capacity-analysis-lb --show-full --show-all --show-cmd --no-conntest "$@"

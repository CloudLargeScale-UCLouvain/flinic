#!/bin/bash

npf local --test scripts/capacity-analysis.npf --cluster host=host bf=bf --show-full --show-all --show-cmd --no-conntest --config n_runs=3  --single-output results-csv/capacity-analysis.csv --result-path results --graph-filename results-graphs/capacity-analysis "$@"

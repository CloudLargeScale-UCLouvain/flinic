#!/bin/bash

# Fault-tolerance experiment (scripts/nexmark-ft.npf), TaskManager killed at KILL_AT s; `vanilla` runs stock Flink on Kafka.
# Extra args go to npf, e.g. --variables QUERY=q11 KILL_AT=100 GEN_DURATION=200
if [ "$1" = vanilla ]; then
    shift
    npf "local+vanilla:Kafka Consumer" --test scripts/nexmark-ft.npf --tags vanilla --cluster storage=storage host=host bf=bf generator=generator --single-output results-csv/ft-vanilla.csv --graph-filename results-graphs/ft-vanilla --result-path results-ft-vanilla --show-full --show-all --show-cmd --no-conntest --keep-parameters --no-graph "$@"
else
    npf "local+flinic:FliNIC" --test scripts/nexmark-ft.npf --cluster storage=storage host=host bf=bf generator=generator --single-output results-csv/ft.csv --graph-filename results-graphs/ft --result-path results-ft --show-full --show-all --show-cmd --no-conntest --keep-parameters --no-graph "$@"
fi

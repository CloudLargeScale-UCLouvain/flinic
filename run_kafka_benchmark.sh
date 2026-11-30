#!/bin/bash
targets=( storage processing smartnic )
set -x

for t in "${targets[@]}"
do
    echo "===== Launching ${t} ====="
    npf local+${t},original:"${t}-original" local+${t},optimized:"${t}-optimized" --cluster processing=host storage=storage smartnic=bf --test scripts/kafka-benchmark.npf --no-conntest --show-full --show-all --show-cmd --single-output results-csv/kafka-benchmark-${t}.csv --result-path results-kafka-benchmark --graph-filename results-graphs/kafka-benchmark-${t} --cache
done

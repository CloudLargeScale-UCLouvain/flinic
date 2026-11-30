#!/bin/bash

# Runs both paths, or only "kafka" or "rdma"; other args go to npf
paths=("local+kafka" "local+rdma")
args=()
for arg in "$@"; do
    case "$arg" in
        kafka)
            paths=("local+kafka")
            ;;
        rdma)
            paths=("local+rdma")
            ;;
        *)
            args+=("$arg")
            ;;
    esac
done

npf "${paths[@]}" --test scripts/latency.npf --cluster host=host storage=storage bf=bf --show-full --show-all --show-cmd --no-conntest --config n_runs=1 --result-path results-latency --no-graph "${args[@]}"

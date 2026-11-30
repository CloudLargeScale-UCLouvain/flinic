#!/bin/bash

# Runs vanilla and flinic, or only the one named ("flinic_host": ingestion on host cores, results-csv/nexmark-host*.csv).
# "lb": load-balancing scheme sweep of the FliNIC path, into results-csv/nexmark[-host]-lb*.csv.
# Other args go to npf, e.g. --variable QUERY=q1
paths=("local+vanilla:Kafka Consumer" "local+flinic:FliNIC")
out=nexmark
args=()
lb=0
for arg in "$@"; do
    case "$arg" in
        vanilla)
            paths=("local+vanilla:Kafka Consumer")
            ;;
        flinic)
            paths=("local+flinic:FliNIC")
            ;;
        flinic_host)
            # separate output files
            paths=("local+flinic_host:FliNIC (host)")
            out=nexmark-host
            ;;
        lb)
            lb=1
            ;;
        *)
            args+=("$arg")
            ;;
    esac
done

# FliNIC paths only (vanilla has no NIC routing), own output files
if [[ $lb -eq 1 ]]; then
    if [[ $out == nexmark-host ]]; then
        paths=("local+flinic_host,lb:FliNIC (host)")
    else
        paths=("local+flinic,lb:FliNIC")
    fi
    out=${out}-lb
fi

npf "${paths[@]}" --test scripts/nexmark.npf --cluster storage=storage host=host bf=bf generator=generator --single-output results-csv/${out}.csv --graph-filename results-graphs/${out} --result-path results-${out} --show-full --show-all --show-cmd --no-conntest --keep-parameters --no-graph "${args[@]}"

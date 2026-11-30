#!/usr/bin/env bash
# Lines of code (non-blank, non-comment) of the SmartNIC client (src/) and the FliNIC source (flink-connector-rdma)

set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
R=flink-components/flink-connector-rdma/src/main
J=$R/java/be/uclouvain/flink/connector/rdma

# Each file is passed as "<group>=<path>"
args=()
add() { local g="$1"; shift; for f in "$@"; do args+=("$g=$f"); done; }
add "client: core pipeline" src/kafka_*.cpp src/kafka_*.h src/kafka_*.hh src/rdma_common.h src/lb_scheme.*
add "client: query parsers" src/parsing/parser_dispatch.h
add "client: load balancing" src/kg_builder.* src/dkg/*
add "source: DataStream source" "$J"/source/*.java
add "source: SQL table source" "$J"/table/*.java
add "source: query mappers" "$J"/mapper/*.java
add "source: native RDMA (C)" "$R"/c/rdma_connection.c
add "not counted: librdkafka benchmarks" src/benchmark_*.cpp

# Prints the code lines per group, then the totals
python3 - "${args[@]}" <<'EOF'
import sys

def sloc(path):
    # Strip // and /* */ comments outside string literals, then count non-blank lines
    src = open(path, encoding="utf-8", errors="replace").read()
    out, i, n = [], 0, len(src)
    while i < n:
        if src.startswith("//", i):
            while i < n and src[i] != "\n":
                i += 1
        elif src.startswith("/*", i):
            j = src.find("*/", i + 2)
            j = n if j < 0 else j + 2
            out.append("\n" * src.count("\n", i, j))
            i = j
        elif src[i] in "\"'":
            j = i + 1
            while j < n and src[j] != src[i]:
                j += 2 if src[j] == "\\" else 1
            out.append(src[i:j + 1])
            i = j + 1
        else:
            out.append(src[i])
            i += 1
    return sum(1 for line in "".join(out).splitlines() if line.strip())

groups = {}
for arg in sys.argv[1:]:
    group, path = arg.split("=", 1)
    groups.setdefault(group, []).append(sloc(path))

totals = {}
for group, counts in groups.items():
    print(f"  {group:40s} {len(counts):3d} files {sum(counts):6d} LoC")
    component = group.split(":")[0]
    if component != "not counted":
        totals[component] = totals.get(component, 0) + sum(counts)
print()
print(f"  {'SmartNIC client (src/)':40s} {totals['client']:16d} LoC")
print(f"  {'FliNIC source (flink-connector-rdma)':40s} {totals['source']:16d} LoC")
EOF

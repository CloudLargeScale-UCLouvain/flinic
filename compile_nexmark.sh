#!/usr/bin/env bash
# Compile all Nexmark query binaries and place them in bin_nexmark/
# Output naming: kafka_ingestion_<query>_<topic>

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

BASE_NAME="kafka_ingestion"
OUT_DIR="${SCRIPT_DIR}/bin_nexmark"
JOBS="${JOBS:-4}"
FORCE=0

usage() {
    echo "Usage: $0 [--force|-f]"
    echo "  --force, -f    Recompile all binaries even if target already exists in ./bin_nexmark"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --force|-f)
            FORCE=1
            shift
            ;;
        --help|-h)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage
            exit 1
            ;;
    esac
done

mkdir -p "${OUT_DIR}"

targets=(
    "q1:BID"
    "q2:BID"
    "q3:AUCTION"
    "q3:PERSON"
    "q5:BID"
    "q8:AUCTION"
    "q8:PERSON"
    "q11:BID"
)

for entry in "${targets[@]}"; do
    query="${entry%%:*}"
    topic="${entry##*:}"
    topic_lower="${topic,,}"

    target_name="${BASE_NAME}_${query}_${topic_lower}"
    target_path="${OUT_DIR}/${target_name}"

    if [[ "${FORCE}" -eq 0 && -f "${target_path}" ]]; then
        echo ">>> Skipping ${target_name} (already exists: ${target_path})"
        continue
    fi

    echo ">>> Building ${target_name} with QUERY=${query} TOPIC=${topic}"
    make clean > /dev/null
    make QUERY="${query}" TOPIC="${topic}" kafka -j "${JOBS}" > /dev/null
    mv -f "${BASE_NAME}" "${target_path}"
done

make clean > /dev/null

echo "Done. Generated binaries in ${OUT_DIR}"

#!/usr/bin/env bash
# Builds every capacity-analysis variant (-DNO_RDMA, -DNO_SELECTION, -DNO_PROJECTION, -DNO_SHUFFLE) into ./bin/

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

BASE_NAME="kafka_ingestion"
OUT_DIR="${SCRIPT_DIR}/bin"
JOBS="${JOBS:-4}"
FORCE=0

usage() {
    echo "Usage: $0 [--force|-f]"
    echo "  --force, -f    Recompile all binaries even if target already exists in ./bin"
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

for use_no_rdma in 0 1; do
for use_no_selection in 0 1; do
for use_no_projection in 0 1; do
for use_no_shuffle in 0 1; do
    extra_flags=""
    suffix=""

    if [[ "${use_no_rdma}" -eq 1 ]]; then
        extra_flags+=" -DNO_RDMA"
        suffix+="_nordma"
    fi
    if [[ "${use_no_selection}" -eq 1 ]]; then
        extra_flags+=" -DNO_SELECTION"
        suffix+="_noselection"
    fi
    if [[ "${use_no_projection}" -eq 1 ]]; then
        extra_flags+=" -DNO_PROJECTION"
        suffix+="_noprojection"
    fi
    if [[ "${use_no_shuffle}" -eq 1 ]]; then
        extra_flags+=" -DNO_SHUFFLE"
        suffix+="_noshuffle"
    fi

    target="${OUT_DIR}/${BASE_NAME}${suffix}"
    if [[ "${FORCE}" -eq 0 && -f "${target}" ]]; then
        echo ">>> Skipping ${BASE_NAME}${suffix} (already exists: ${target})"
        continue
    fi

    echo ">>> Building ${BASE_NAME}${suffix} with CFLAGS=\"${extra_flags# }\""

    make clean > /dev/null
    CFLAGS="${extra_flags}" make kafka -j "${JOBS}" > /dev/null
    mv -f "${BASE_NAME}" "${target}"
done
done
done
done

make clean > /dev/null

echo "Done. Generated binaries in ${OUT_DIR}"

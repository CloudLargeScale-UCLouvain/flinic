# Experiment scripts

The experiments are [NPF](https://github.com/tbarbette/npf) scripts. Each one starts the components
on the testbed roles (`host`, `bf`, `storage`, `generator`, see the top-level README), runs one point
of its parameter space, and collects the `RESULT-*` values its components print. The `run_*.sh`
scripts in the repository root hold the exact invocations; extra arguments are passed to NPF, e.g.
`--variables QUERY=q1 PARALLELISM=4` or `--config n_runs=1`.

CPU usage over time is sampled on the host and on the SmartNIC by the modules in `../modules/`
(`cpuload-v2*`) and stored as per-second series in the `*-TLOAD.csv` files.

## Scripts

| Script | Launcher | Measures |
|---|---|---|
| `kafka-benchmark.npf` | `run_kafka_benchmark.sh` | Kafka consumption throughput of the stock and patched librdkafka, on the storage machine, the host and the SmartNIC |
| `capacity-analysis.npf` | `run_capacity_analysis.sh` | SmartNIC ingestion throughput with selection and projection on or off |
| `capacity-analysis-lb.npf` | `run_capacity_analysis-lb.sh` | Ingestion throughput and per-task load for the static hash, DKG and key-group load balancing on a skewed topic |
| `latency.npf` | `run_latency.sh` | End-to-end latency from Kafka to Flink, vanilla (`--tags kafka`) and FliNIC (`--tags rdma`), raw samples in `results-csv/latency/` |
| `nexmark.npf` | `run_nexmark.sh` | Nexmark q1, q2, q3, q5, q8, q11 at parallelism 1-8: achieved rate, host and SmartNIC CPU; builds `vanilla`, `flinic` and `flinic_host` (ingestion on host cores); `./run_nexmark.sh lb` sweeps the load-balancing schemes on q5, q8 and q11 |
| `nexmark-ft.npf` | `run_ft.sh` | Fault tolerance: a TaskManager is killed at `KILL_AT` s; throughput, CPU, checkpoints over time, and an exactly-once check of the output |

The capacity analyses read the topics `fruits-1` and `zipf1-fruits-1`, and the Kafka benchmark reads
`benchmark-test`. They must be filled beforehand with the `flink-components` generator; the top-level
README gives the commands we used.

## Fault-tolerance helpers (`ft/`)

| File | Role |
|---|---|
| `flink_timeseries.py` | Per-second input rate, output rate and checkpoint count, scraped from Flink's metrics |
| `window_watermark.py` | Final watermark of the window operator: the reference keeps only the windows the job could close |
| `q3_reference.sql` | q3 reference: the same query in batch mode over the Kafka data |
| `q11_reference.py` | q11 reference computed in Python (batch Flink does not support session windows) |
| `compare_outputs.py` | Compares the committed output files with the reference as multisets of rows |

`nexmark-ft.npf` prints `RESULT-FT-EQUAL 1` when the output matches the reference exactly, with the
number of missing and extra rows.

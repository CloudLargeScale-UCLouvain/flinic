# FliNIC

FliNIC offloads the ingestion of a Flink job onto a SmartNIC. Instead of Flink consuming Kafka itself,
a process on the SmartNIC consumes the Kafka topics, parses the JSON events, applies the query's
selection and projection, partitions the events by key, and writes them over RDMA directly into the
Flink source tasks. Under key skew, the SmartNIC also balances the load across the Flink tasks: after a
short learning phase, it reassigns heavy keys (DKG) or key groups to subtasks so that each one receives
a similar load. The FliNIC control plane derives what to push down from the Flink SQL query and
rewrites the query plan so that its sources read from the SmartNIC.

```
Kafka broker ──► SmartNIC (BlueField-2)                         ──RDMA──► Flink (host)
                 consume → parse → select/project → partition/balance     RDMA source → query
```

This repository holds the raw data of the paper with the scripts that plot its figures, and everything
needed to rebuild the system and run the experiments again.

## Repository map

| Path | Content |
|---|---|
| `src/` | SmartNIC ingestion (C++), see [`src/README.md`](src/README.md) |
| `flink-components/` | Flink RDMA connector and Flink jobs (Java), see [`flink-components/README.md`](flink-components/README.md) |
| `nexmark-generator/` | Nexmark event generator (Java), see [`nexmark-generator/README.md`](nexmark-generator/README.md) |
| `control-plane/` | Control plane: SQL queries, plan rewriting, compiled plans, see [`control-plane/README.md`](control-plane/README.md) |
| `scripts/` | NPF experiment scripts, see [`scripts/README.md`](scripts/README.md) |
| `run_*.sh`, `compile_*.sh` | Experiment launchers and ingestion build variants |
| `plots/` | Plot scripts for the paper figures |
| `results-csv/` | Raw measurements of the paper: the data its figures are plotted from |
| `deps/` | Patches and configurations for librdkafka, Flink and Kafka |
| `cluster/` | NPF descriptions of the testbed machines |
| `modules/` | NPF modules (CPU load sampling) |
| `test/` | Hash compatibility and key-group tests |
| `simdjson/` | Vendored simdjson (amalgamated release) |

## Regenerating the figures from the paper's data

`results-csv/` holds the raw data of the paper: the CSV files we measured on our testbed and plotted
the paper's figures from. All figures except `librdkafka.pdf` can be regenerated from it, without the
testbed. This only needs Python 3.10 and LaTeX (the plot scripts render text with LaTeX, in Linux
Libertine):

```
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && source .venv/bin/activate
gunzip results-csv/latency/*.gz      # latency samples are shipped compressed
python3 plots/plots-nexmark.py queries
```

Each plot script writes its PDF into `plots/`:

| Paper | Figure | Plot | Data in `results-csv/` |
|---|---|---|---|
| Fig. 7 | `librdkafka.pdf` | `python3 plots/plot-librdkafka.py librdkafka` | not shipped (`motivation/*.perf`) |
| Fig. 9a | `latency-point-low-latency-rate50000.pdf` | `python3 plots/plots-latency.py points` | `latency/*-fmb1-fmw1-*` |
| Fig. 9b | `latency-fmb-diff-rate50000-fmw1000.pdf` | `python3 plots/plots-latency.py fmb-diff` | `latency/*-fmw1000-*` |
| Fig. 10 | `kafka-benchmark.pdf` | `python3 plots/plots-capacity-analysis.py kafka-benchmark` | `kafka-benchmark-*.csv` |
| Fig. 11 | `capacity-analysis-selection-projection.pdf` | `python3 plots/plots-capacity-analysis.py s_p` | `capacity-analysis.csv` |
| Fig. 12 | `capacity-analysis-lb.pdf` | `python3 plots/plots-capacity-analysis.py lb` | `capacity-analysis-lb*.csv` |
| Fig. 13 | `nexmark-cpu-{q1,q2,q3,q5,q8,q11}.pdf`, `nexmark-cpu-legend.pdf` | `python3 plots/plots-nexmark.py queries` | `nexmark*-TLOAD.csv` |
| Fig. 14 | `ft-paper.pdf` | `python3 plots/plot-ft.py --paper q3:long1:1:0 q11:long3:2:1 --kill-at 100` | `ft[-vanilla]-q3-long1*.csv`, `ft[-vanilla]-q11-long3*.csv` |

`librdkafka.pdf` needs `perf` captures that are too large to ship;
[`src/README.md`](src/README.md#librdkafka-cpu-breakdown) explains how to record them.
`plots-latency.py points` also tries to draw a second operating point that is not part of the paper;
it reports the missing data and skips it.

## Rerunning the experiments

To rebuild the system and measure the data again, you need a testbed like ours: a host with a
SmartNIC, a Kafka machine and a generator machine. We used a BlueField-2, but nothing in the code is
specific to it: any SmartNIC that runs Linux on its own cores and reaches the host over RDMA (verbs and
RDMA CM), such as a BlueField-3, should work once the core masks and addresses below are adapted; we
only tested the BlueField-2. The sections below describe the testbed, what to adapt to your machines,
how to build everything, and how to run each experiment.

### Testbed

The experiments run on three servers connected by an RDMA network, plus the BlueField-2 installed in
the host. Each of the four has an NPF role, described in `cluster/*.node` and assigned by the NPF
`--cluster` arguments of the `run_*.sh` scripts:

| NPF role | Runs |
|---|---|
| `host` | Flink cluster running the queries, control plane, latency jobs |
| `bf` | BlueField-2 DPU installed in the host: the SmartNIC ingestion (Arm) |
| `storage` | Kafka broker (`deps/kafka/`), and the generator cluster in the default configuration |
| `generator` | Nexmark generator cluster, for the fault-tolerance runs and the Nexmark runs with NPF tag `remotegen` (the paper's configuration) |

Only the Nexmark and fault-tolerance experiments use the generator machine. The other experiments
generate their data on `storage`, so they need just the host, its SmartNIC and the storage machine.

### Software

| Component | Version | Notes |
|---|---|---|
| Apache Flink | 1.20.0 | with `deps/flink/` patches (needed for the load balancers) and configurations |
| Apache Kafka | 4.0.0 (Scala 2.13) | KRaft mode, `deps/kafka/server.properties` |
| librdkafka | 2.13.0 | with `deps/librdkafka/` patches, built on the host and on the SmartNIC |
| protobuf | 34.1 | `protoc` and the C++ library, on the host and on the SmartNIC |
| Java / Maven | JDK 17, Maven 3.9 | Flink itself is built with its `./mvnw` (Maven 3.8.6) |
| Python | 3.10 | `pip install -r requirements.txt` |
| NPF | | experiment driver, <https://github.com/tbarbette/npf> |
| LaTeX | | the plot scripts render text with LaTeX (Linux Libertine) |
| rdma-core | | `libibverbs`, `librdmacm` on the host and on the SmartNIC |

### Adapting the testbed

The scripts are written for our testbed: they contain its addresses, absolute paths and core numbers.
Everything below must match your machines before building and running anything.

#### Assumptions

- The `host`, `storage` and `generator` machines share a filesystem (NFS in our testbed) mounted at the
  same path, so that the repository, Flink and Kafka are reached with the same absolute paths from all
  three. The SmartNIC has its own copy of the repository (`make copy_to_smartnic`).
- NPF runs on the host and reaches every machine, the host included, over SSH without a password
  prompt (an `ssh-agent` with the key loaded).
- The user has password-less `sudo` on every machine: the scripts pin processes to cores with real-time
  priority (`chrt`, `taskset`) and kill leftover processes.

#### Machines: `cluster/*.node`

One file per NPF role (`host`, `storage`, `bf`, `generator`), loaded by the `--cluster` arguments of
the `run_*.sh` scripts. Only two keys matter: `addr`, the SSH address of the machine, and `user`, the SSH
user if it differs from yours. The NIC lines describe our machines but are not used by the scripts.

#### Network addresses

The machines talk over an RDMA network (`10.100.0.0/24` for us). The addresses appear literally in the
files listed here; replace them everywhere (`grep -rn 10.100.0.1:9094`, etc.):

| Address | What it is | Where |
|---|---|---|
| `10.100.0.1:9094` | Kafka broker on the storage machine, `EXTERNAL` listener: consumed by vanilla Flink on the host and by the SmartNIC ingestion | `-b` arguments and `KAFKA_BOOTSTRAP`/`BROKER` in `scripts/*.npf`; `control-plane/queries/tables*.sql` and the shipped `control-plane/plans/*_plan_original.json` (vanilla plans); `scripts/ft/q3_reference.sql`; default of `--bootstrapServers` in `flink-components` jobs and of `-b` in `src/benchmark_*test.cpp` |
| `10.101.0.1:9096` | The same broker, `EXTERNALGEN` listener, reached from the generator machine | `--kafkaProducerAddress` in `scripts/nexmark.npf` and `scripts/nexmark-ft.npf` |
| `10.100.0.5` | RDMA address of the host, where the Flink RDMA sources listen and the SmartNIC connects | `RDMA_SERVER` in `src/kafka_ingestion.cpp` (compiled in: change it before building on the SmartNIC) and in `scripts/latency.npf` |
| listeners | Advertised addresses of the broker | `listeners` and `advertised.listeners` in `deps/kafka/server.properties` |
| `mvanliefde@192.168.100.2:kafka-rdma` | SSH user and address of the SmartNIC, and the repository copy on it | `copy_to_smartnic` target of the `Makefile` |

The alloyed plans use `localhost` as the address of the RDMA sources (they bind on the host), so they
need no change.

#### Paths: `%late_variables` of `scripts/*.npf`

Each script starts with a `%late_variables` block; edit it in the file directly. The paths it holds
point to:

| Variable | Machine | Points to |
|---|---|---|
| `FLINK_HOME`, `FLINK_BIN` | host (shared) | Patched Flink 1.20.0 install (`deps/flink/`) and its `bin/`; the generator clusters use the same install with `conf-storage/`, `conf-generator/`. |
| `FLINK_CONF_FT` | host | Configuration folder that `nexmark-ft.npf` creates from `${FLINK_HOME}/conf` for the fault-tolerance cluster (any writable path) |
| `KAFKA_HOME` | storage, host (shared) | Kafka 4.0.0 install (`deps/kafka/`) |
| `CONTROL_PLANE` | host | `control-plane/` of this repository |
| `GENERATOR_JAR` | generator, storage (shared) | `nexmark-generator/target/flink-examples-1.0-SNAPSHOT.jar` (`nexmark*.npf`), or `flink-components/generator/target/generator-1.0-SNAPSHOT.jar` (`latency.npf`) |
| `FLINK_JOB`, `RDMA_JOB_JAR` | host | `flink-components/rdma-job/target/rdma-job-1.0-SNAPSHOT.jar` |
| `VENV_SOURCE` | host | Python virtual environment with `requirements.txt` installed |
| `FT_DIR` | host | Local scratch folder for the fault-tolerance output and reference (needs several GB free) |
| `BF_REPO` | SmartNIC | Repository copy on the SmartNIC (target of `make copy_to_smartnic`), holding the `bin*/` binaries |
| `LIBRDKAFKA_LIB` | SmartNIC | `lib/` of the patched librdkafka built on the SmartNIC |
| `LIBRDKAFKA_LIB_HOST`, `BIN_NEXMARK_HOST` | host | `lib/` of the patched librdkafka built on the host, and the x86 `bin_nexmark/` (`flinic_host` variant) |
| `PATH`, `LIBRDKAFKA_PATH` | storage, host, SmartNIC | In `kafka-benchmark.npf`: the repository on each machine (holding `benchmark_test` and `benchmark_original_test`), and the `lib/` of the patched (`optimized`) and unpatched (`original`) librdkafka on each machine |

Paths outside these blocks:

- `capacity-analysis*.npf` add the Flink `lib/` to `LD_LIBRARY_PATH` when starting the cluster, and pass
  the SmartNIC's librdkafka `lib/` to the ingestion command.
- `flink-components/flink-connector-rdma/Makefile` compiles the JNI library with the JDK 17 include
  folders and this repository's `src/` as absolute include paths.

#### Cores

Our host has 32 cores and the SmartNIC 8. The scripts pin each component with these variables; keep
them disjoint if your core counts differ:

| Variable | Pins | Our value |
|---|---|---|
| `CPUMIN`–`CPUMAX` | Flink TaskManager on the host; also the cores whose load is sampled | 16–31 |
| `JOBMANAGER_CPU` | Flink JobManager on the host | 15 |
| `TASKSET` | SmartNIC ingestion (hexadecimal core mask) | `0xFc` (cores 2–7) |
| `TASKSET_HOST_INGEST` | Ingestion on host cores (`flinic_host`) | `0xFC000000` (cores 26–31) |

`numberOfTaskSlots: 16` in `deps/flink/conf/config.yaml` must cover the highest parallelism used (8).

The TaskManager and SmartNIC ingestion cores are isolated from the kernel scheduler with the `isolcpus`
boot parameter. On the host, the TaskManager has a whole NUMA node to itself (`isolcpus=16-31`, the
second of our two nodes). On the SmartNIC, every core but core 0 is isolated (`isolcpus=1-7`), and
core 0 is left to the system and control processes.

### Setup

Build in this order. Each step names the machines it runs on and points to the README with the
details; steps without a README give the commands.

1. **System packages**: a C++ toolchain, CMake, `pkg-config` and the rdma-core development files on
   the machines that build C++ code (host, SmartNIC, storage); JDK 17 on the machines that run Flink or
   Kafka (host, storage, generator); Maven and Python 3.10 on the host. On Ubuntu:
   ```
   sudo apt install build-essential cmake pkg-config libibverbs-dev librdmacm-dev
   sudo apt install openjdk-17-jdk                         # host, storage, generator
   sudo apt install maven python3-venv                     # host
   ```
   NPF is installed on the host, see <https://github.com/tbarbette/npf>.
2. **protobuf 34.1** (host, SmartNIC, storage): `protoc` generates the message classes, and the
   ingestion links the C++ library. Build it on each machine:
   ```
   git clone --recurse-submodules -b v34.1 https://github.com/protocolbuffers/protobuf.git && cd protobuf
   cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -Dprotobuf_BUILD_TESTS=OFF -DCMAKE_INSTALL_PREFIX=$HOME/protobuf/install
   cmake --build build -j && cmake --install build
   export PATH=$HOME/protobuf/install/bin:$PATH
   ```
3. **librdkafka** (host, SmartNIC, storage): build the patched 2.13.0, see
   [`deps/librdkafka/README.md`](deps/librdkafka/README.md). The Kafka benchmark also needs an unpatched
   2.13.0 build on the same machines (the same commands without `git apply`, into another prefix).
4. **Flink** (host, shared with storage and generator): build the patched Flink 1.20.0 and install the
   configurations, see [`deps/flink/README.md`](deps/flink/README.md).
5. **Kafka** (storage): install Kafka 4.0.0 and start the broker, see
   [`deps/kafka/README.md`](deps/kafka/README.md).
6. **Protobuf sources** (host): generate the C++ and Java message classes from `control-plane/proto/`:
   ```
   make protobuf
   ```
7. **Java** (host): the RDMA connector and Flink jobs, see
   [`flink-components/README.md`](flink-components/README.md), and the Nexmark generator, see
   [`nexmark-generator/README.md`](nexmark-generator/README.md):
   ```
   cd flink-components && FLINK_HOME=<flink> mvn package && cd ..
   cd nexmark-generator && mvn package && cd ..
   ```
8. **SmartNIC ingestion** (SmartNIC, and host for the `flinic_host` variant): see
   [`src/README.md`](src/README.md). `make copy_to_smartnic` copies the sources to `~/kafka-rdma`
   on the SmartNIC (`BF_REPO`); set your SSH user and the SmartNIC's address in its `Makefile`
   target first. Then build every variant in that copy, against the patched librdkafka built on the
   SmartNIC in step 3:
   ```
   make copy_to_smartnic                                   # on the host, then on the SmartNIC:
   export PKG_CONFIG_PATH=$HOME/librdkafka/install/lib/pkgconfig:$HOME/protobuf/install/lib/pkgconfig
   export LD_LIBRARY_PATH=$HOME/librdkafka/install/lib     # becomes the binaries' rpath
   ./compile_nexmark.sh && ./compile_latency.sh && ./compile_capacity_analysis.sh
   ```
   `./compile_nexmark.sh` on the host, with the same variables, builds the x86 binaries of
   `flinic_host`.
9. **Python** (host): `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`.

The compiled query plans are shipped in `control-plane/plans/`, so the experiments do not need to
recompile them; [`control-plane/README.md`](control-plane/README.md) explains how to regenerate them.

### Running the experiments

Each figure has a run script that writes its CSV files into `results-csv/`, replacing the shipped
data; the plot commands above then draw the figures from the new data.

| Figure | Run |
|---|---|
| `librdkafka.pdf` | perf capture, see [`src/README.md`](src/README.md#librdkafka-cpu-breakdown) |
| `latency-point-low-latency-rate50000.pdf` | `./run_latency.sh --variables FETCH_MIN_BYTES=1 FETCH_MAX_WAIT_MS=1` |
| `latency-fmb-diff-rate50000-fmw1000.pdf` | `./run_latency.sh --variables "FETCH_MIN_BYTES=[1*1048576]" FETCH_MAX_WAIT_MS=1000` |
| `kafka-benchmark.pdf` | `./run_kafka_benchmark.sh` |
| `capacity-analysis-selection-projection.pdf` | `./run_capacity_analysis.sh` |
| `capacity-analysis-lb.pdf` | `./run_capacity_analysis-lb.sh` |
| `nexmark-cpu-{q1,q2,q3,q5,q8,q11}.pdf`, `nexmark-cpu-legend.pdf` | `./run_nexmark.sh --tags remotegen` and `./run_nexmark.sh flinic_host --tags remotegen` |
| `ft-paper.pdf` | `./run_ft.sh` and `./run_ft.sh vanilla`, see below |

The Kafka benchmark and the capacity analyses read three topics that must be filled beforehand with
the `flink-components` generator. In our experiments we generated them like this, on the storage
machine, from `$FLINK_HOME` with its generator cluster running
(`FLINK_CONF_DIR=conf-storage bin/start-cluster.sh`, stopped with `bin/stop-cluster.sh` afterwards):

```
./bin/flink run -p 1 <repository>/flink-components/generator/target/generator-1.0-SNAPSHOT.jar \
    --bootstrap-servers localhost:9092 --topic fruits-1 --count 40000000 --type fruits
./bin/flink run -p 1 <repository>/flink-components/generator/target/generator-1.0-SNAPSHOT.jar \
    --bootstrap-servers localhost:9092 --topic zipf1-fruits-1 --count 40000000 --type fruits --skew true --zipfExponent 1.0
./bin/flink run -p 1 <repository>/flink-components/generator/target/generator-1.0-SNAPSHOT.jar \
    --bootstrap-servers localhost:9092 --topic benchmark-test --count 100000000 --type fruits
```

The fault-tolerance runs (3 runs per query and system, TaskManager killed at 100 s, generator stopped
at 200 s):

```
./run_ft.sh --variables QUERY=q3 KILL_AT=100 GEN_DURATION=200 --config n_runs=3 \
    --single-output results-csv/ft-q3-long1.csv --result-path results-ft-q3-long1
./run_ft.sh vanilla --variables QUERY=q3 KILL_AT=100 GEN_DURATION=200 --config n_runs=3 \
    --single-output results-csv/ft-vanilla-q3-long1.csv --result-path results-ft-vanilla-q3-long1
./run_ft.sh --variables QUERY=q11 KILL_AT=100 GEN_DURATION=200 --config n_runs=3 \
    --single-output results-csv/ft-q11-long3.csv --result-path results-ft-q11-long3
./run_ft.sh vanilla --variables QUERY=q11 KILL_AT=100 GEN_DURATION=200 --config n_runs=3 \
    --single-output results-csv/ft-vanilla-q11-long3.csv --result-path results-ft-vanilla-q11-long3
```

The figure shows one run per query and system: `q3:long1:1:0` plots FliNIC run 1 and vanilla run 0 of
q3 (`run_index` in the CSV files).

Each run also checks exactly-once delivery: the committed output of the job must equal a reference
computed from the same Kafka data (`RESULT-FT-EQUAL 1`).

`nexmark.npf` also queries a Prometheus server on the host (`localhost:9090`, scraping the Flink
reporters on ports 9250-9270) for a throughput sanity check (`RESULT-FLINK-*`). It is optional and
not used by any figure: without it, these values are 0.

`kafka-benchmark.npf` compiles `benchmark_test` and `benchmark_original_test` itself on each machine at
every run (`zsh -c "make ..."`; zsh is just our shell, change it in the script if needed). That build
uses the `PKG_CONFIG_PATH` of the machine's shell, which must point to its librdkafka and protobuf
builds.

Some scripts leave a Flink cluster running after their last point (e.g. `latency.npf` and
`capacity-analysis-lb.npf` on the host, the generator cluster on the generator machine): check for
leftover Flink processes after a run and stop them by hand.

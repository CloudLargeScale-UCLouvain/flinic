# SmartNIC ingestion

`kafka_ingestion` runs on the BlueField-2 and replaces Flink's Kafka source. Each thread owns a set
of Kafka partitions and one RDMA connection per Flink source subtask:

1. **Consume**: the patched librdkafka (`deps/librdkafka/`) hands every message to
   `message_callback` on its broker thread, which only copies the JSON payload into a buffer.
2. **Fetch boundary**: once per processed Fetch response, `fetch_boundary_callback` parses the
   whole buffer with simdjson.
3. **Select, project, partition** (`parsing/parser_dispatch.h`): one parser per query, compiled in
   with `QUERY=...`. It drops the events the query filters out, keeps only the fields the query
   reads (a protobuf message from `control-plane/proto/`), and hashes the key exactly like Flink SQL
   (`kafka_hashcode.cpp`, `kafka_keygrouping.cpp`) to pick the subtask. The stateless queries (q1, q2)
   have no key: each thread sends to its own subtask.
4. **Send**: at every Fetch boundary, each queue sends what it accumulated with one RDMA send.

With `-C <port>`, the ingestion also takes part in Flink checkpoints (`kafka_control.cpp`): the RDMA
source's enumerator asks for checkpoint `n`, the ingestion inserts a marker carrying the next Kafka
offset of each partition into every queue, and after a failure it restarts from the offsets of the
restored checkpoint. It exits with code 3 when the session is lost, so that a supervisor relaunches it.

Load balancing (`lb_scheme.hh`) defaults to a static hash; `-D` enables DKG (`dkg/`, heavy-hitter
aware) and `-K` a key-group based scheme (`kg_builder.cpp`), both after a learning phase of `-L` events
(keyed queries only, not q1/q2).

## Build

Build on the target: Arm binaries on the SmartNIC, x86 binaries on the host. First generate the
protobuf sources on the host (`make protobuf`, protoc 34.1), then copy the tree to the SmartNIC
(`make copy_to_smartnic`).

```
export PKG_CONFIG_PATH=<librdkafka>/lib/pkgconfig:<protobuf>/lib/pkgconfig
make QUERY=q1 kafka                  # one query: q1, q2, q3, q5, q8, q11
make QUERY=q3 TOPIC=AUCTION kafka    # q3 and q8 read two topics: one binary per topic
make LATENCY=1 kafka                 # appends the Kafka timestamp to each event (latency experiment)
CFLAGS=-DNO_SHUFFLE make kafka       # also -DNO_SELECTION, -DNO_PROJECTION, -DNO_RDMA
```

Run `make clean` between two variants: the object files are shared.

The experiments use the binaries built by the `compile_*.sh` scripts in the repository root:

| Script | Output | Used by |
|---|---|---|
| `compile_nexmark.sh` | `bin_nexmark/kafka_ingestion_<query>_<topic>` | Nexmark and fault-tolerance experiments |
| `compile_latency.sh` | `bin_latency/` (all with `LATENCY=1`) | latency experiment |
| `compile_capacity_analysis.sh` | `bin/` (all toggle combinations) | capacity analysis |

## Main options

| Flag | Meaning |
|---|---|
| `-b` | Kafka bootstrap server |
| `-t` | topic |
| `-p` | number of partitions of the topic |
| `-j` | number of ingestion threads |
| `-P` | Flink source parallelism (RDMA queues per thread) |
| `-B` | RDMA batch size in events (receiver buffer sizing, must match the Flink side) |
| `-R` | RDMA slot size per event in bytes (must match the Flink side) |
| `-c` | JSON buffer capacity in messages |
| `-w`, `-m` | `fetch.wait.max.ms`, `fetch.min.bytes` of the Kafka consumer |
| `-f` | first RDMA port |
| `-x` | run duration in seconds (0: no limit) |
| `-C` | control port of the RDMA source enumerator (fault tolerance) |
| `-D`, `-K`, `-L` | DKG or key-group load balancing, learning length |

## librdkafka CPU breakdown

`benchmark_test.cpp` (one thread, patched librdkafka) and `benchmark_original_test.cpp` (application
thread + broker thread, stock librdkafka) only consume a topic. `librdkafka.pdf` profiles both on the
SmartNIC (cores 4-7):

```
make benchmark benchmark_original
sudo perf record -C 4-7 -e task-clock -c 100000 -g --call-graph dwarf -o benchmark_test.data -- \
    chrt -r 50 taskset 0xF0 ./benchmark_test -b 10.100.0.1:9094 -m 1000000 -s 10 -x 30
perf script -i benchmark_test.data > motivation/benchmark_test.perf     # run on the SmartNIC
```

Repeat with `benchmark_original_test` (linked against stock librdkafka), set the number of consumed
messages of each run in `RUNS` of `plots/plot-librdkafka.py`, and plot with
`python3 plots/plot-librdkafka.py librdkafka`.

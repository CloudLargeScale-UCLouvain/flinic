# Flink components

Maven multi-module project (Flink 1.20, Java 17). Build everything from this directory:

```
make -C .. protobuf                      # generate the Java protobuf classes first (from the repository root)
FLINK_HOME=<flink install> mvn package
```

Building `flink-connector-rdma` also compiles its JNI library (`librdmaconnection.so`, needs
rdma-core and a JDK 17; the include paths are in `flink-connector-rdma/Makefile`) and copies the
connector jar and the library into `$FLINK_HOME/lib`, where the SQL queries load them.

## Modules

| Module | Content | Used by |
|---|---|---|
| `flink-connector-rdma` | RDMA source for Flink: DataStream `RDMASource` and the `rdma` SQL table source | all FliNIC experiments |
| `rdma-job` | `SimpleRDMAJob` (read and discard), `LatencyJob` (Kafka), `RDMALatencyJob` (SmartNIC), `TableRDMAJob` | capacity analysis, latency |
| `generator` | `DataStreamJob`: rate-limited generator of sensor and fruit events into Kafka | latency, capacity analysis |
| `library` | Event classes shared by the jobs | |
| `benchmark-job` | Plain Kafka consumer job | |

The fat jar of `rdma-job` starts `SimpleRDMAJob`; pass `-c LatencyJob` or `-c RDMALatencyJob` to
`flink run` for the latency jobs.

## RDMA source

Each source subtask listens on its own port (`first-port` + subtask index); the SmartNIC ingestion
opens one RDMA connection per ingestion thread to every subtask. The native side (`src/main/c/`)
posts receive buffers and polls completions; the Java reader (`RDMAReader`) maps each received
batch of protobuf events to records with a per-query mapper (`mapper/`).

Watermarks are generated per SmartNIC connection, like Kafka's per-partition watermarks, when the
SQL table declares a `WATERMARK`.

**Checkpoints.** With a control port (`control-port` table option), the split enumerator keeps a TCP
session with the ingestion. When Flink starts checkpoint `n`, the enumerator asks the SmartNIC to
insert marker `n` into every RDMA queue; each reader pauses a connection once its marker arrives and
triggers the checkpoint when all its connections did (barrier alignment). The marker carries the next
Kafka offset of each partition, which the readers store in their state. After a failure, the readers
report the restored offsets to the enumerator, and the relaunched ingestion resumes Kafka from there.

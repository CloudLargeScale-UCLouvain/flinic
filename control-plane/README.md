# FliNIC control plane

The control plane turns a Flink SQL query into a FliNIC deployment. It extends Alloy, which is why
some files and options carry that name (`alloy.py`, `RUN_ALLOY`, the *alloyed* plans). It compiles the
query with Flink, finds in the plan which fields each source needs, which filters apply right after
the source and which key the first exchange partitions by, and from that produces:

- the **alloyed plan** (`plans/<q>_plan_alloyed.json`): Flink's compiled plan where each Kafka scan is
  replaced by the `rdma` table source, and the pushed-down filters, projections and the first
  exchange are removed (the SmartNIC already partitions the events);
- the **protobuf schema** of each source (`proto/<q>_<topic>.proto`, plus `.bounds.json` with the
  maximum serialized size): the projected event the SmartNIC sends over RDMA;
- the **pushdown description** (`plans/<q>_alloy_plan.yaml`): selection, projection and partitioning
  per topic.

The SmartNIC parsers in `src/parsing/parser_dispatch.h` implement these pushdowns for the six Nexmark
queries of the paper.

## Usage

`control-plane.py` connects to a running Flink cluster (`JOBMANAGER_RPC_ADDRESS`, REST port 8081)
and runs from this directory. Its mode is set by `EXECUTION_MODE`:

| Mode | Effect |
|---|---|
| `COMPILE` | Compile `queries/<q>.sql` and write the alloyed plan, protobuf schemas and pushdown description |
| `RUN` | Run the original plan: vanilla Flink reading Kafka (the baseline) |
| `RUN_ALLOY` | Run the alloyed plan: Flink reading the SmartNIC over RDMA |

```
JOBMANAGER_RPC_ADDRESS=localhost EXECUTION_MODE=RUN_ALLOY QUERY=q1 PARALLELISM=4 python3 control-plane.py
```

Other variables: `PARALLELISM`, `AGG_PHASE_STRATEGY` (the paper uses `ONE_PHASE`), `CHECKPOINT_INTERVAL`
(enables checkpointing), `ALLOY_PLAN`/`ORIGINAL_PLAN`/`TABLES_FILE` (alternative plans or table
definitions), and `RDMA_ADDRESS`, `RDMA_FIRST_PORT`, `RDMA_BATCH_SIZE`, `RDMA_OBJECT_SIZE`,
`RDMA_NTHREADS` (options of the `rdma` source written into the alloyed plan at compile time).

## Files

| Path | Content |
|---|---|
| `queries/q*.sql` | Nexmark queries q1, q2, q3, q5, q8, q11 |
| `queries/tables.sql` | Kafka source tables (`bid`, `auction`, `person`) and blackhole sinks |
| `plans/`, `proto/` | Compiled plans and schemas used in the paper |
| `alloy.py` | Plan analysis and rewriting |
| `control-plane.py` | Entry point (compile or run a query) |
| `compile_all_queries.sh` | `COMPILE` for every query |
| `make_ft_plan.py` | Fault-tolerance variant of a plan: exactly-once filesystem sink, and a control port per `rdma` source |
| `flink-sql-connector-kafka-3.3.0-1.20.jar` | Flink Kafka SQL connector loaded by the vanilla plans |

## Recompiling the plans

The plans are shipped, so the experiments do not recompile them. To regenerate them:

```
./compile_all_queries.sh        # needs a running Flink cluster, uses ONE_PHASE aggregation
make protobuf                   # from the repository root: regenerate the C++ and Java message classes
```

import json
import os
import time
import yaml
from alloy import Graph, write_alloy_plan, write_alloy_protobuf
import json

# ALLOY_PLAN overrides the plan RUN_ALLOY executes (e.g. the fault-tolerance variant from make_ft_plan.py)
alloy_filename = os.environ.get("ALLOY_PLAN", f'plans/{os.environ.get("QUERY","query")}_plan_alloyed.json')
alloy_yaml = f'plans/{os.environ.get("QUERY","query")}_alloy_plan.yaml'
# ORIGINAL_PLAN / TABLES_FILE override the RUN-mode plan and the table DDL (e.g. the vanilla fault-tolerance run)
filename = os.environ.get("ORIGINAL_PLAN", f'plans/{os.environ.get("QUERY","query")}_plan_original.json')
table_filename = os.environ.get("TABLES_FILE", f'queries/{os.environ.get("TABLES","tables")}.sql')
query_filename = f'queries/{os.environ.get("QUERY","query")}.sql'

def create_tables(t_env):
    with open(table_filename) as f:
        sql = f.read()
        for statement in sql.split(";"):
            if statement.strip():
                t_env.execute_sql(statement)

def setup_table_env():
    from pathlib import Path

    from pyflink.java_gateway import get_gateway
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

    gateway = get_gateway()
    string_class = gateway.jvm.String
    string_array = gateway.new_array(string_class, 0)
    stream_env = gateway.jvm.org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
    j_stream_exection_environment = stream_env.createRemoteEnvironment(
        f"{os.environ['JOBMANAGER_RPC_ADDRESS']}",
        8081,
        string_array
    )
    env = StreamExecutionEnvironment(j_stream_exection_environment)
    env.set_parallelism(int(os.environ.get("PARALLELISM", "1")))
    if os.environ.get("DISABLE_OPERATOR_CHAINING", 'False').lower() in ('true', '1', 't'):
        env.disable_operator_chaining()
    table_env = StreamTableEnvironment.create(env)

    # Generate a proper file URI for the jar in the current directory
    jar_uri = Path("flink-sql-connector-kafka-3.3.0-1.20.jar").absolute().as_uri()

    t_env=table_env
    t_env.get_config().set(
        "pipeline.classpaths", jar_uri
    )
    table_env.get_config().set("parallelism.default", os.environ.get("PARALLELISM", "1"))

    # Idle source subtasks must not hold back the watermark (baked into the plan at compile time)
    t_env.get_config().set("table.exec.source.idle-timeout", "1 s")

    # ONE_PHASE drops the local pre-aggregation (needed for alloyed plans; read at compile time)
    agg_phase_strategy = os.environ.get("AGG_PHASE_STRATEGY") # AGG_PHASE_STRATEGY=ONE_PHASE
    if agg_phase_strategy:
        t_env.get_config().set("table.optimizer.agg-phase-strategy", agg_phase_strategy)

    t_env.get_config().get_configuration().set_string("table.plan.force-recompile", "true")

    # Fault tolerance (nexmark-ft.npf): checkpointing + automatic restarts, off unless asked.
    checkpoint_interval = os.environ.get("CHECKPOINT_INTERVAL")  # e.g. "5 s"
    if checkpoint_interval:
        cfg = t_env.get_config()
        cfg.set("execution.checkpointing.interval", checkpoint_interval)
        cfg.set("execution.checkpointing.timeout", "60 s")
        cfg.set("execution.checkpointing.tolerable-failed-checkpoints", "1000")
        cfg.set("execution.checkpointing.storage", "filesystem")
        cfg.set("execution.checkpointing.dir", os.environ.get("CHECKPOINT_DIR", "file:///tmp/flinic-ft/checkpoints"))
        cfg.set("restart-strategy.type", "fixed-delay")
        cfg.set("restart-strategy.fixed-delay.attempts", "1000")
        cfg.set("restart-strategy.fixed-delay.delay", "1 s")
    return t_env

def setup_sql_tables(t_env):
    # Create source and sink tables
    create_tables(t_env)

    # Drop the catalog if it already exists to avoid conflicts.
    t_env.execute_sql('DROP CATALOG IF EXISTS alloy;')

    with open(query_filename) as f:
        query_sql = f.read()

    insert_sql = f"""
    COMPILE PLAN '{filename}' FOR
    {query_sql}
    """

    try:
        os.remove(filename)
    except FileNotFoundError:
        pass

    t_env.execute_sql(insert_sql)

def compile_plan():
    with open(filename, "r") as f:
        plan = json.load(f)

    graph = Graph(plan)

    alloy_plan = graph.get_alloy_plan()

    print(alloy_plan)
    generated_proto_files = write_alloy_protobuf(
        graph=graph,
        query_name=os.environ.get("QUERY", "query"),
        output_dir="proto"
    )
    print("Generated protobuf files:", generated_proto_files)

    rdma_source_options = {
        "address": os.environ.get("RDMA_ADDRESS", "localhost"),
        "first-port": os.environ.get("RDMA_FIRST_PORT", "8061"),
        "batch-size": os.environ.get("RDMA_BATCH_SIZE", "8192"),
        "object-size": os.environ.get("RDMA_OBJECT_SIZE", "128"),
        "nthreads": os.environ.get("RDMA_NTHREADS", "1"),
        "query": os.environ.get("QUERY", "query"),
    }
    new_plan = graph.apply_alloy_plan(alloy_plan, rdma_source_options=rdma_source_options)

    with open(alloy_filename, "w+") as f:
        f.write(new_plan)
    envoy_yaml = write_alloy_plan(alloy_plan)
    # set num_sources

    num_sources = os.environ.get("NUM_SOURCES", "2")
    for topic in envoy_yaml:
        envoy_yaml[topic]["num_sources"] = int(num_sources)
        envoy_yaml[topic]["num_partitions"] = int(num_sources)
    print(envoy_yaml)
    with open(alloy_yaml, 'w+') as file:
        yaml.dump(envoy_yaml, file)

def run_plan(t_env, alloy=False):
    if alloy:
        t_env.execute_sql(f"EXECUTE PLAN '{alloy_filename}'")
    else:
        t_env.execute_sql(f"EXECUTE PLAN '{filename}'")

# The first attempts typically fail while Flink is starting up, but it will eventually succeed.
MAX_RETRIES = 5

def main():
    for attempt in range(MAX_RETRIES):
        t_env = setup_table_env()
        time.sleep(5)
        try:
            setup_sql_tables(t_env)
            break
        except Exception as e:
            print(f"Error executing SQL (attempt {attempt + 1}/{MAX_RETRIES})")
            if attempt > 1:
                print(e)
            if attempt + 1 == MAX_RETRIES:
                raise
            time.sleep(2)
    execution_mode = os.environ.get("EXECUTION_MODE","RUN")
    if execution_mode == "COMPILE":
        compile_plan()
    elif execution_mode == "RUN_ALLOY":
        run_plan(t_env, alloy=True)
    elif execution_mode == "RUN":
        run_plan(t_env, alloy=False)
    else:
        raise ValueError(f"Unknown EXECUTION_MODE: {execution_mode}")

if __name__ == "__main__":
    main()

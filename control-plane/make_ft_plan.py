"""Derive the fault-tolerance job: an exactly-once filesystem sink, plus NIC control ports for FliNIC.
Usage: python3 make_ft_plan.py <query> <out_dir> <nthreads> <batch_size> [wm_delay_s]
       python3 make_ft_plan.py --vanilla <query> <out_dir> <tables_out> [wm_delay_s]
"""
import json
import re
import sys


def sink_options(out_dir):
    # Short roll intervals so every row lands in a committed file at the next checkpoint.
    return {
        "connector": "filesystem",
        "path": f"file://{out_dir}",
        "format": "csv",
        "sink.rolling-policy.rollover-interval": "2 s",
        "sink.rolling-policy.inactivity-interval": "2 s",
        "sink.rolling-policy.check-interval": "1 s",
    }


def widen_watermark(rex, delay_s):
    # `rowtime - INTERVAL x SECOND`: the literal holds milliseconds
    for op in rex.get("operands", []):
        if op.get("kind") == "LITERAL" and str(op.get("type", "")).startswith("INTERVAL"):
            op["value"] = str(int(delay_s) * 1000)


def ft_plan(query, out_dir, nthreads, batch_size, wm_delay_s=None):
    with open(f"plans/{query}_plan_alloyed.json") as f:
        plan = json.load(f)
    for node in plan["nodes"]:
        if "scanTableSource" in node:
            options = node["scanTableSource"]["table"]["resolvedTable"]["options"]
            if options.get("connector") == "rdma":
                options["control-port"] = str(int(options["first-port"]) - 1)
                options["nthreads"] = nthreads
                options["batch-size"] = batch_size
            if wm_delay_s:
                scan = node["scanTableSource"]
                for ability in scan.get("abilities", []):
                    if ability.get("type") == "WatermarkPushDown":
                        widen_watermark(ability["watermarkExpr"], wm_delay_s)
                for spec in scan["table"]["resolvedTable"]["schema"].get("watermarkSpecs", []):
                    widen_watermark(spec["expression"]["rexNode"], wm_delay_s)
                    spec["expression"]["serializableString"] = re.sub(
                        r"INTERVAL '\d+' SECOND", f"INTERVAL '{wm_delay_s}' SECOND", spec["expression"]["serializableString"])
        if "dynamicTableSink" in node:
            node["dynamicTableSink"]["table"]["resolvedTable"]["options"] = sink_options(out_dir)
    with open(f"plans/{query}_ft_plan_alloyed.json", "w") as f:
        json.dump(plan, f, indent=2)
    print(f"wrote plans/{query}_ft_plan_alloyed.json")


def vanilla_tables(query, out_dir, tables_out, wm_delay_s=None):
    with open("queries/tables.sql") as f:
        statements = f.read().split(";")
    with_clause = "WITH (\n" + ",\n".join(f"    '{k}' = '{v}'" for k, v in sink_options(out_dir).items()) + "\n)"
    sink = re.compile(rf"CREATE TABLE nexmark_{query}\b")
    hits = 0
    for i, s in enumerate(statements):
        if sink.search(s):
            statements[i], n = re.subn(r"WITH\s*\(.*\)\s*$", with_clause, s.rstrip(), flags=re.S)
            hits += n
    if hits != 1:
        sys.exit(f"nexmark_{query} sink not found in queries/tables.sql")
    text = ";".join(statements)
    if wm_delay_s:
        # Minutes when possible: SECOND(2) rejects values above 99, and Flink rejects a larger precision
        s_ = int(wm_delay_s)
        interval = f"INTERVAL '{s_ // 60}' MINUTE" if s_ % 60 == 0 else f"INTERVAL '{s_}' SECOND"
        text = re.sub(r"(WATERMARK FOR .*? - )INTERVAL '\d+' SECOND", rf"\g<1>{interval}", text)
    with open(tables_out, "w") as f:
        f.write(text)
    print(f"wrote {tables_out}")


if __name__ == "__main__":
    if sys.argv[1] == "--vanilla":
        vanilla_tables(*sys.argv[2:6])
    else:
        ft_plan(*sys.argv[1:6])

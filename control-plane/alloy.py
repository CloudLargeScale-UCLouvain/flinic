import json
import os
import re
from collections import defaultdict
from typing_extensions import Self
import yaml
from typing import List

SOURCE_CONNECTOR = "rdma"
RDMA_SOURCE_DEFAULT_OPTIONS = {
    "address": "localhost",
    "first-port": "8061",
    "batch-size": "8192",
    "object-size": "128",
    "nthreads": "1",
}

class Operator:
    """A node of a Flink compiled plan, with its upstream (pred) and downstream (succ) operators."""
    def __init__(self, operator_id: int, desc: dict):
        self.operator_id: int = operator_id
        self.desc: dict = desc
        self.pred = []
        self.succ = []

    def add_pred(self, pred: Self):
        self.pred += [pred]

    def add_succ(self, succ: Self):
        self.succ += [succ]

    def __json__(self):
        return f"Operator [{self.operator_id}]"

def extract_source_table(operator: Operator) -> str:
    return operator.desc["scanTableSource"]["table"]["identifier"].split('.')[-1]

class Graph:
    """Operator graph of a Flink compiled plan (JSON), with its sources and sinks."""

    def __init__(self, plan: dict):
        def create_graph(plan: dict):
            operators = {}
            for node in plan["nodes"]:
                operators[node["id"]] = Operator(node["id"], node)

            for edge in plan["edges"]:
                operators[edge["target"]].add_pred(operators[edge["source"]])
                operators[edge["source"]].add_succ(operators[edge["target"]])
            return operators

        self.plan: dict = plan
        self.operators: dict = create_graph(plan)
        self.sources = []
        self.sinks = []

        for o in self.operators.values():
            if "scanTableSource" in o.desc.keys():
                self.sources += [o]
            elif "dynamicTableSink" in o.desc.keys():
                self.sinks += [o]


    def get_sinks_fields(self):
        if len(self.sinks) != 1:
            return []
        return [c["name"] for c in self.sinks[0].desc["dynamicTableSink"]["table"]["resolvedTable"]["schema"]["columns"]]

    def get_sources_fields(self):
        if len(self.sources) < 1:
            return []
        fields = {}
        for s in self.sources:
            fields[extract_source_table(s)]= [c["name"] for c in s.desc["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]]
        return fields

    def track_fields_projection(self, succ: Operator, fields):
        def track_embedded_operands(projection: dict) -> int:
            for o in projection["operands"]:
                if "inputIndex" in o:
                    return o["inputIndex"]
                elif "operands" in o:
                    return track_embedded_operands(o)

        projector_node = None
        new_fields = []
        if "projection" in succ.desc and succ.desc["projection"]:
            projector_node = succ
            for p in succ.desc["projection"]:
                if "inputIndex" in p:
                    new_fields += [fields[p["inputIndex"]]]
                else:
                    index = track_embedded_operands(p)
                    if index:
                        new_fields += [fields[index]]
        return (new_fields, projector_node)

    def get_projections(self):
        fields = {}
        for s in self.sources:
            if len(s.succ) == 1:
                print(s.operator_id)
                fields[extract_source_table(s)] = (self.track_fields_projection(s.succ[0], [c["name"] for c in s.desc["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]]), s)
        return fields

    def get_selections(self):
        def backtrack_field(inputIndex: int, pred) -> str:
            for p in pred:
                if "outputType" in p.desc.keys():
                    return p.desc["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"][inputIndex]["name"]
                else:
                    return backtrack_field(inputIndex, p.pred)

        def extract_binary_operands(operands: dict, pred) -> str:
            if not "operands" in operands.keys():
                if "value" in operands.keys():
                    return str(operands["value"])
                elif "inputIndex" in operands.keys() :
                    return str(backtrack_field(operands["inputIndex"], pred))
                else:
                    return ""

            left = extract_binary_operands(operands["operands"][0], pred)
            right = extract_binary_operands(operands["operands"][1], pred)
            condition_operator = operands["internalName"]
            condition_operator = str.replace(condition_operator, "$1", " " + right)
            condition_operator = str.replace(condition_operator, "$", left + " ")
            return condition_operator

        def extraxt_search_operands(operands: dict, pred) -> str:
            ranges = [str(x["lower"]["value"]) for x in operands["operands"][1]["sarg"]["ranges"]]
            return backtrack_field(operands["operands"][0]["inputIndex"], pred) + " in " + "|".join(ranges)

        def extract_operands(condition: dict, pred) -> str:
            if condition["syntax"] == "BINARY":
                return extract_binary_operands(condition, pred)
            elif condition["syntax"] == "INTERNAL" and "SEARCH" in condition["internalName"]:
                return extraxt_search_operands(condition, pred)

        def extract_source(operator: Operator) -> str:
            if "scanTableSource" in operator.desc:
                return extract_source_table(operator)
            else:
                return extract_source(operator.pred[0])

        ret = {}
        for s in self.sources:
            if len(s.succ) == 1:
                operator = s.succ[0]
                if "condition" in operator.desc.keys() and operator.desc["condition"]:
                    condition: dict = operator.desc["condition"]
                    selection: str = extract_operands(condition, operator.pred)
                    ret[extract_source(operator)] = (selection, operator)
        return ret

    def get_partitions(self):
        def find_partitionner(operator: Operator) :
            fields = []
            if isinstance(operator.desc["outputType"], str):
                fields = re.findall('`([^`]*)`', operator.desc["outputType"])
                types = re.findall(r'`[^`]+`\s+(\w+)', operator.desc["outputType"])
            else:
                fields = [c["name"] for c in operator.desc["outputType"]["fields"]]
                types = [c["fieldType"] for c in operator.desc["outputType"]["fields"]]
            if operator.desc["type"] == "stream-exec-exchange_1":
                return ([{"attribute": fields[i], "field_type": types[i] } for i in operator.desc["inputProperties"][0]["requiredDistribution"]["keys"]], operator)
            else:
                for succ in operator.succ:
                    return find_partitionner(succ)

        partition = {}
        for s in self.sources:
            partition[extract_source_table(s)] = find_partitionner(s)
        return partition

    def get_alloy_plan(self) -> dict:
        selections = self.get_selections()
        projections = self.get_projections()
        partitions = self.get_partitions()

        ret = defaultdict(dict)
        for s, v in selections.items():
            ret[s]["selections"] = v
        for s, v in projections.items():
            ret[s]["projections"] = v
        for s, v in partitions.items():
            ret[s]["partitions"] = v

        return ret

    def get_projected_source_schemas_for_protobuf(self) -> dict:
        projections = self.get_projections()
        schemas = {}
        for source, projection_data in projections.items():
            projected_fields = projection_data[0][0]
            source_operator = projection_data[1]
            columns = source_operator.desc["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]
            source_types = {column["name"]: column["dataType"] for column in columns}

            if not projected_fields:
                raise ValueError(f"No projected fields found for source {source}.")

            proto_fields = []
            used_field_names = set()
            for field_number, field_name in enumerate(projected_fields, 1):
                if field_name not in source_types:
                    raise ValueError(f"Projected field '{field_name}' not found in source schema for {source}.")
                sanitized_field_name = sanitize_proto_identifier(field_name)
                if sanitized_field_name in used_field_names:
                    raise ValueError(
                        f"Duplicate projected field name '{sanitized_field_name}' for source {source}."
                    )
                used_field_names.add(sanitized_field_name)
                sql_type = source_types[field_name]
                proto_type = map_sql_type_to_protobuf_type(sql_type)

                max_payload_bytes = None
                if proto_type == "string":
                    if is_timestamp_sql_type(sql_type):
                        max_payload_bytes = estimate_timestamp_string_max_bytes(sql_type)
                    else:
                        max_payload_bytes = parse_bounded_string_max_bytes(sql_type)

                max_encoded_bytes = estimate_protobuf_field_max_bytes(
                    proto_type=proto_type,
                    field_number=field_number,
                    max_string_bytes=max_payload_bytes,
                )
                proto_fields.append(
                    {
                        "field_number": field_number,
                        "name": sanitized_field_name,
                        "sql_type": sql_type,
                        "proto_type": proto_type,
                        "max_payload_bytes": max_payload_bytes,
                        "max_encoded_bytes": max_encoded_bytes,
                    }
                )
            schemas[source] = proto_fields
        return schemas

    def apply_alloy_plan(
            self,
            alloy_plan=None,
            apply_projection: bool = True,
            apply_selection: bool = True,
            apply_partition: bool = True,
            rdma_source_options: dict = None) -> dict:

        def bypass_node(new_plan: dict, operator_id: int):
            def find_target_node(edges: list, sid: int):
                return next(e["target"] for e in edges if e["source"] == sid)

            def delete_edge(new_plan: dict, operator_id: int):
                edges = []
                nodes = []
                for e in new_plan["edges"]:
                    if not e["target"] == operator_id and not e["source"] == operator_id:
                        edges += [e]
                for n in new_plan["nodes"]:
                    if not n["id"] == operator_id:
                        nodes += [n]
                new_plan["edges"] = edges
                new_plan["nodes"] = nodes


            for e in new_plan["edges"]:
                if e["target"] == operator_id:
                    e["target"] = find_target_node(new_plan["edges"], operator_id)
                    delete_edge(new_plan, operator_id)

        def apply_projection(new_plan: dict, alloy_plan):
            def remove_columns(node, fields) :
                """Returns the old-to-new field index mapping, to propagate to the next operators."""
                columns = []
                new_input_indexes = {}
                index = 0
                new_index = 0
                for c in node["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]:
                    if c["name"] in fields:
                        columns += [c]
                        new_input_indexes[index] = new_index
                        new_index += 1
                    index += 1
                node["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"] = columns
                node["outputType"] = {"type" : "ROW", "fields": [{"name": cc["name"], "fieldType": cc["dataType"]} for cc in columns]}
                return new_input_indexes

            def change_next_operator_projection_indexes(nodes, source: Operator, index_mapping):
                def replace_input_index(proj, index_mapping):
                    if "inputIndex" in proj:
                        proj["inputIndex"] = index_mapping[proj["inputIndex"]]
                    else:
                        [replace_input_index(o, index_mapping) for o in proj.get("operands", [])]

                for n in nodes:
                    if n["id"] == source.succ[0].operator_id:
                        for p in n.get("projection", []):
                            replace_input_index(p, index_mapping)

            def remove_watermark_spec(node, fields, index_mapping):
                watermarks = []
                removed = []
                for w in node["scanTableSource"]["table"]["resolvedTable"]["schema"]["watermarkSpecs"]:
                    if w["rowtimeAttribute"] in fields:
                        w["expression"]["rexNode"]["operands"][0]["inputIndex"] = index_mapping[w["expression"]["rexNode"]["operands"][0]["inputIndex"]]
                        watermarks += [w]
                    else:
                        removed += [w["expression"]["rexNode"]["operands"][0]["inputIndex"]]
                node["scanTableSource"]["table"]["resolvedTable"]["schema"]["watermarkSpecs"] = watermarks
                return removed

            def remove_watermark_ability(node, fields, removed, index_mapping):
                if not "abilities" in node["scanTableSource"]:
                    return
                abilities = []
                for a in node["scanTableSource"]["abilities"]:
                    if not a["watermarkExpr"]["operands"][0]["inputIndex"] in removed:
                        a["watermarkExpr"]["operands"][0]["inputIndex"] = index_mapping[a["watermarkExpr"]["operands"][0]["inputIndex"]]
                        new_fields = []
                        for f in a["producedType"]["fields"]:
                            if f["name"] in fields:
                                new_fields += [f]
                            a["producedType"]["fields"] = new_fields
                        abilities += [a]
                if len(abilities) == 0:
                    node["scanTableSource"].pop("abilities", None)
                else:
                    node["scanTableSource"]["abilities"] = abilities

            def change_output_type(node, fields):
                new_fields = []
                for f in node["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]:
                    if f["name"] in fields:
                        new_fields += [{"name": f["name"], "fieldType": f["dataType"]}]
                node["outputType"] = {"type": "ROW", "fields": new_fields}

            def has_output_order_changed(node):
                prev_index = -1
                for field in node["projection"]:
                    if field["inputIndex"] < prev_index:
                        return True
                    prev_index = field["inputIndex"]
                return False

            def new_projection_mapping(node):
                return {i: field["inputIndex"] for i, field in enumerate(node["projection"])}

            def reorder_source_fields(new_plan, node: Operator, new_mapping):
                fields = []
                schemas = []
                for op in new_plan["nodes"]:
                    if op["id"] == node.operator_id:
                        for _,v in new_mapping.items():
                            field = op["outputType"]["fields"][v]
                            fields += [{"name": field["name"], "fieldType": field["fieldType"]}]
                            schemas += [{"name": field["name"], "dataType": field["fieldType"]}]
                        op["outputType"]["fields"] = fields
                        op["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"] = schemas

                        if "watermarkSpecs" in op["scanTableSource"]["table"]["resolvedTable"]["schema"]:
                            attribute = op["scanTableSource"]["table"]["resolvedTable"]["schema"]["watermarkSpecs"][0]["rowtimeAttribute"]
                            index = next(i for i, field in enumerate(schemas) if field["name"] == attribute)
                            op["scanTableSource"]["table"]["resolvedTable"]["schema"]["watermarkSpecs"][0]["expression"]["rexNode"]["operands"][0]["inputIndex"] = index
                            op["scanTableSource"]["abilities"][0]["watermarkExpr"]["operands"][0]["inputIndex"] = index
                        return

            def check_can_bypass_projection_node(node: Operator):
                if node["condition"]:
                    return False
                if len(node["projection"]) != len(self.operators[node["id"]].pred[0].desc["outputType"]["fields"]):
                    return False
                for p in node["projection"]:
                    if p["kind"] == "CALL":
                        return False
                return True

            source = alloy_plan[1]
            fields = alloy_plan[0][0]
            for n in new_plan["nodes"]:
                if n["id"] == source.operator_id:
                    new_input_indexes = remove_columns(n, fields)
                    change_next_operator_projection_indexes(new_plan["nodes"], source, new_input_indexes)
                    removed = remove_watermark_spec(n, fields, new_input_indexes)
                    remove_watermark_ability(n, fields, removed, new_input_indexes)
                    change_output_type(n, fields)
                elif "calc" in n["type"] and "source" in self.operators[n["id"]].pred[0].desc["type"]:
                    if check_can_bypass_projection_node(n):
                        if has_output_order_changed(n):
                            new_input_indexes = new_projection_mapping(n)
                            reorder_source_fields(new_plan, self.operators[n["id"]].pred[0], new_input_indexes)
                        bypass_node(new_plan, n["id"])

        def apply_selections(new_plan: dict, alloy_plan):
            for n in new_plan["nodes"]:
                if n["id"] == alloy_plan[1].operator_id:
                    can_be_removed = True
                    for p in n.get("projection", []):
                        if not "inputIndex" in p:
                            can_be_removed = False
                    if can_be_removed:
                        bypass_node(new_plan, alloy_plan[1].operator_id)
                    else:
                        n["condition"] = None


        def apply_partitions(new_plan: dict, alloy_plan):
            bypass_node(new_plan, alloy_plan[1].operator_id)

        def assert_output_type_is_dict(node: Operator):
            if isinstance(node["outputType"], str):
                columns = []
                for field in node["scanTableSource"]["table"]["resolvedTable"]["schema"]["columns"]:
                    columns += [{"name": field["name"], "fieldType": field["dataType"]}]
                node["outputType"] = {"type": "ROW", "fields": columns}

        source_index = 0

        def replace_source_connector(node: Operator):
            nonlocal source_index
            new_options = {"connector": SOURCE_CONNECTOR}
            effective_rdma_options = RDMA_SOURCE_DEFAULT_OPTIONS.copy()
            if rdma_source_options:
                for option_key, option_value in rdma_source_options.items():
                    if option_value is not None:
                        effective_rdma_options[option_key] = str(option_value)
            # Each source gets its own port range: first-port + 1000 per source
            try:
                base_port = int(effective_rdma_options.get("first-port", "0"))
                effective_rdma_options["first-port"] = str(base_port + (source_index * 1000))
            except (ValueError, TypeError):
                pass
            new_options.update(effective_rdma_options)
            # Abilities (incl. WatermarkPushDown) are kept: the rdma source applies the watermark strategy
            node["scanTableSource"]["table"]["resolvedTable"]["options"] = new_options
            source_index += 1

        def replace_catalog_name(node: Operator):
            node["scanTableSource"]["table"]["identifier"] = node["scanTableSource"]["table"]["identifier"].replace("default", "alloy")

        if not alloy_plan:
            alloy_plan = self.get_alloy_plan()
        new_plan = self.plan.copy()

        for node in new_plan["nodes"]:
            if "source" in node["type"]:
                assert_output_type_is_dict(node)
                replace_source_connector(node)
                replace_catalog_name(node)


        for v in alloy_plan.values():
            selections = v.get("selections", None)
            projections = v.get("projections", None)
            partitions = v.get("partitions", None)
            if partitions and apply_partition:
                apply_partitions(new_plan, partitions)
            if selections and apply_selection:
                apply_selections(new_plan, selections)
            if projections and apply_projection:
                apply_projection(new_plan, projections)

        return json.dumps(new_plan, indent=2)

def write_alloy_plan(plan, apply_projection:bool=True, apply_selection:bool=True, apply_partition:bool=True):
    def write_selections(selections):
        if " in " in selections:
            splitted = selections.split(" in ")
            return [{"attribute": splitted[0].strip(), "value": splitted[1].strip()}]
        elif " = " in selections:
            splitted = selections.split(" = ")
            return [{"attribute": splitted[0].strip(), "value": splitted[1].strip()}]
        else:
            return []

    ret = dict()
    for k,v in plan.items():
        topic = k.replace('`','')
        ret[topic] = dict()
        ret[topic]["projections"] = v.get("projections", [[None]])[0][0]
        if ret[topic]["projections"] is None:
            ret[topic]["projections"] = []
        ret[topic]["selections"] = v.get("selections", [None])[0]
        if ret[topic]["selections"] is None:
            ret[topic]["selections"] = []
        else:
            print("Test")
            ret[topic]["selections"] = write_selections(ret[topic]["selections"])
        if v.get("partitions", None) is not None:
            ret[topic]["partition"] = v.get("partitions", [None])[0]
            if ret[topic]["partition"] is None or not apply_partition:
                ret[topic]["partition"] = []
        else:
            ret[topic]["partition"] = []
    return ret

def sanitize_proto_identifier(identifier: str) -> str:
    sanitized = re.sub(r"[^a-zA-Z0-9_]", "_", identifier.replace("`", ""))
    sanitized = re.sub(r"_+", "_", sanitized).strip("_")
    if not sanitized:
        return "field"
    if sanitized[0].isdigit():
        sanitized = f"_{sanitized}"
    return sanitized

def to_pascal_case(identifier: str) -> str:
    parts = re.split(r"[^a-zA-Z0-9]+", identifier)
    parts = [part for part in parts if part]
    if not parts:
        return "Message"
    return "".join(part[:1].upper() + part[1:] for part in parts)

def get_message_name(query_name: str, source_name: str) -> str:
    return f"{to_pascal_case(query_name)}{to_pascal_case(sanitize_proto_identifier(source_name))}Event"

def protobuf_varint_size(value: int) -> int:
    if value < 0:
        raise ValueError(f"Varint size requires non-negative value, got {value}.")
    size = 1
    while value > 0x7F:
        value >>= 7
        size += 1
    return size

def protobuf_field_tag_size(field_number: int, wire_type: int) -> int:
    key = (field_number << 3) | wire_type
    return protobuf_varint_size(key)

def sql_type_to_upper_name(sql_type) -> str:
    return str(sql_type.get("type", "") if isinstance(sql_type, dict) else sql_type).upper().strip()

def is_timestamp_sql_type(sql_type) -> bool:
    return "TIMESTAMP" in sql_type_to_upper_name(sql_type)

FLINK_UNBOUNDED_STRING_SENTINEL = 2147483647

def parse_bounded_string_max_bytes(sql_type) -> int:
    type_name = sql_type_to_upper_name(sql_type)
    match = re.match(r"^(?:VAR)?CHAR\s*\(\s*(\d+)\s*\)$", type_name)
    if match:
        size = int(match.group(1))
        if size >= FLINK_UNBOUNDED_STRING_SENTINEL:
            raise ValueError(
                f"Unbounded string type '{sql_type}' is not allowed for protobuf size upper-bound computation. "
                "Define an explicit cap with VARCHAR(n) or CHAR(n)."
            )
        if size <= 0:
            raise ValueError(f"Invalid bounded string size in type '{sql_type}'.")
        return size
    if type_name.startswith("VARCHAR") or type_name.startswith("CHAR") or type_name == "STRING":
        raise ValueError(
            f"Unbounded string type '{sql_type}' is not allowed for protobuf size upper-bound computation. "
            "Use bounded VARCHAR(n) or CHAR(n)."
        )
    raise ValueError(f"Type '{sql_type}' is not a string type.")

def parse_timestamp_precision(sql_type) -> int:
    if isinstance(sql_type, dict) and "precision" in sql_type:
        return int(sql_type["precision"])

    type_name = sql_type_to_upper_name(sql_type)
    match = re.search(r"TIMESTAMP\s*\(\s*(\d+)\s*\)", type_name)
    if match:
        return int(match.group(1))

    # Use a conservative default when precision is omitted.
    return 6

def timestamp_has_timezone(sql_type) -> bool:
    type_name = sql_type_to_upper_name(sql_type)

    if "WITHOUT TIME ZONE" in type_name or "WITHOUT_TIME_ZONE" in type_name:
        return False
    if (
        "WITH TIME ZONE" in type_name
        or "WITH LOCAL TIME ZONE" in type_name
        or "WITH_TIME_ZONE" in type_name
        or "WITH_LOCAL_TIME_ZONE" in type_name
    ):
        return True

    # Bare TIMESTAMP is interpreted without timezone.
    return False

def estimate_timestamp_string_max_bytes(sql_type) -> int:
    precision = parse_timestamp_precision(sql_type)
    timezone_bytes = 6 if timestamp_has_timezone(sql_type) else 0
    # YYYY-MM-DDTHH:MM:SS (19) + optional .fraction + optional +HH:MM (6)
    return 19 + (1 + precision if precision > 0 else 0) + timezone_bytes

def estimate_protobuf_field_max_bytes(proto_type: str, field_number: int, max_string_bytes: int = None) -> int:
    if proto_type == "string":
        if max_string_bytes is None:
            raise ValueError("String field requires max_string_bytes for upper-bound computation.")
        tag = protobuf_field_tag_size(field_number, 2)
        return tag + protobuf_varint_size(max_string_bytes) + max_string_bytes
    if proto_type in ("int32", "int64"):
        # int32/int64 varint upper bound is 10 bytes for signed values.
        tag = protobuf_field_tag_size(field_number, 0)
        return tag + 10
    raise ValueError(f"Unsupported protobuf type '{proto_type}' for size estimation.")

def map_sql_type_to_protobuf_type(sql_type) -> str:
    type_name = sql_type_to_upper_name(sql_type)
    if type_name.startswith("VARCHAR") or type_name.startswith("CHAR") or type_name == "STRING":
        return "string"
    if type_name == "BIGINT":
        return "int64"
    if type_name in ("INT", "INTEGER"):
        return "int32"
    if "TIMESTAMP" in type_name:
        return "string"
    raise ValueError(
        f"Unsupported SQL type '{sql_type}'. Supported types are String, BIGINT, INT/INTEGER and TIMESTAMP."
    )

def build_protobuf_message(query_name: str, source_name: str, proto_fields: List[dict]) -> str:
    message_name = get_message_name(query_name, source_name)
    lines = [
        'syntax = "proto3";',
        'option java_package = "be.uclouvain.flink.connector.rdma.protobuf";',
        "",
        f"message {message_name} {{",
    ]
    for index, field in enumerate(proto_fields, 1):
        lines.append(f"  {field['proto_type']} {field['name']} = {index};")
    lines.append("}")
    lines.append("")
    return "\n".join(lines)

def write_alloy_protobuf(graph: Graph, query_name: str, output_dir: str = "proto") -> List[str]:
    os.makedirs(output_dir, exist_ok=True)
    generated_files = []
    schemas = graph.get_projected_source_schemas_for_protobuf()
    for source_name, proto_fields in schemas.items():
        source_identifier = sanitize_proto_identifier(source_name)
        file_name = f"{query_name}_{source_identifier}.proto"
        file_path = os.path.join(output_dir, file_name)
        protobuf_content = build_protobuf_message(query_name, source_name, proto_fields)
        with open(file_path, "w+") as output_file:
            output_file.write(protobuf_content)
        generated_files.append(file_path)

        fields_metadata = []
        max_message_bytes = 0
        for field in proto_fields:
            field_info = {
                "field_number": field["field_number"],
                "name": field["name"],
                "sql_type": str(field["sql_type"]),
                "protobuf_type": field["proto_type"],
                "max_encoded_bytes": field["max_encoded_bytes"],
            }
            if field.get("max_payload_bytes") is not None:
                field_info["max_payload_bytes"] = field["max_payload_bytes"]
            fields_metadata.append(field_info)
            max_message_bytes += field["max_encoded_bytes"]

        bounds_file_name = f"{query_name}_{source_identifier}.bounds.json"
        bounds_file_path = os.path.join(output_dir, bounds_file_name)
        bounds_payload = {
            "query": query_name,
            "source": source_name,
            "message_name": get_message_name(query_name, source_name),
            "max_message_bytes": max_message_bytes,
            "fields": fields_metadata,
        }
        with open(bounds_file_path, "w+") as bounds_file:
            bounds_file.write(json.dumps(bounds_payload, indent=2))
        generated_files.append(bounds_file_path)
    return generated_files

import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_path", type=str)
    parser.add_argument("--output_dir", type=str, default="")
    parser.add_argument("--apply", action="store_true", default=False)
    parser.add_argument("--projection", action="store_true", default=False)
    parser.add_argument("--selection", action="store_true", default=False)
    parser.add_argument("--partition", action="store_true", default=False)
    args = parser.parse_args()

    with open(args.input_path) as f:
        plan = json.load(f)

    graph = Graph(plan)
    alloy_plan = graph.get_alloy_plan()

    if args.apply:
        new_plan = graph.apply_alloy_plan(
            alloy_plan=alloy_plan,
            apply_projection=args.projection,
            apply_selection=args.selection,
            apply_partition=args.partition
        )
        with open(f"{args.output_dir}/compiled_plan.json", "w+") as f:
            f.write(new_plan)
        print(write_alloy_plan(alloy_plan, args.projection, args.selection, args.partition))
        print(yaml.dump(write_alloy_plan(alloy_plan, args.projection, args.selection, args.partition)))
    else:
        print(alloy_plan)

if __name__ == "__main__":
    main()

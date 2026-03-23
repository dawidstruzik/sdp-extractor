"""
Schema extractor for Spark Declarative Pipelines.

Loads pipeline Python modules, captures all table/view registrations via a local
GraphElementRegistry, and exports the declared schemas to JSON.

By default, StructType schemas are serialized directly (no Spark needed).
DDL string schemas (e.g. "a INT, b STRING") are returned as raw strings unless
--parse-ddl is passed, which starts a local SparkSession to parse them.

Usage:
    python schema_extractor.py example_pipeline.py -o output.schema.json
    python schema_extractor.py --parse-ddl example_pipeline.py
"""

from __future__ import annotations

import importlib.util
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from pyspark.pipelines.graph_element_registry import (
    GraphElementRegistry,
    graph_element_registration_context,
)
from pyspark.pipelines.output import (
    MaterializedView,
    Output,
    Sink,
    StreamingTable,
    Table,
    TemporaryView,
)
from pyspark.sql.types import ArrayType, MapType, StructType

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.pipelines.flow import Flow


@dataclass
class LocalGraphElementRegistry(GraphElementRegistry):
    """In-memory registry that captures pipeline definitions without a Spark server.

    PySpark ships a similar class in its test suite (pyspark.pipelines.tests), but it
    is not included in the pip-distributed package, so we provide our own.
    """

    _outputs: list[Output] = field(default_factory=list)
    _flows: list[Flow] = field(default_factory=list)
    _sql_texts: list[tuple[str, Path]] = field(default_factory=list)

    def register_output(self, output: Output) -> None:
        self._outputs.append(output)

    def register_flow(self, flow: Flow) -> None:
        self._flows.append(flow)

    def register_sql(self, sql_text: str, file_path: Path) -> None:
        self._sql_texts.append((sql_text, file_path))

    @property
    def outputs(self) -> Sequence[Output]:
        return self._outputs

    @property
    def flows(self) -> Sequence[Flow]:
        return self._flows


def _output_kind(output: Output) -> str:
    """Map an Output subclass to its string label for JSON output."""
    if isinstance(output, MaterializedView):
        return "materialized_view"
    if isinstance(output, StreamingTable):
        return "streaming_table"
    if isinstance(output, TemporaryView):
        return "temporary_view"
    if isinstance(output, Sink):
        return "sink"
    return "unknown"


def _type_to_dict(data_type: Any) -> dict[str, Any]:
    """Recursively convert a Spark DataType to a portable dict representation."""
    result: dict[str, Any] = {"type": data_type.simpleString()}

    if isinstance(data_type, StructType):
        result["fields"] = [
            {"name": f.name, "nullable": f.nullable, **_type_to_dict(f.dataType)}
            for f in data_type.fields
        ]
    elif isinstance(data_type, ArrayType):
        result["element"] = _type_to_dict(data_type.elementType)
    elif isinstance(data_type, MapType):
        result["key"] = _type_to_dict(data_type.keyType)
        result["value"] = _type_to_dict(data_type.valueType)

    return result


def _struct_type_to_columns(st: StructType) -> list[dict[str, Any]]:
    """Convert a StructType to a flat list of column descriptors."""
    return [
        {"name": f.name, "nullable": f.nullable, **_type_to_dict(f.dataType)} for f in st.fields
    ]


def _resolve_schema(
    output: Output, spark_session: Any | None = None
) -> tuple[list[dict[str, Any]] | None, str]:
    """Return (columns_list, resolution_method) for an output.

    Only Table subclasses (MaterializedView, StreamingTable) carry a schema.
    TemporaryView and Sink do not.

    resolution_method is one of: "struct_type", "ddl_string", "ddl_string_unparsed", "none".
    """
    if not isinstance(output, Table):
        return None, "none"

    schema = output.schema
    if schema is None:
        return None, "none"

    if isinstance(schema, StructType):
        return _struct_type_to_columns(schema), "struct_type"

    if isinstance(schema, str):
        if spark_session is not None:
            # fromDDL is typed as -> DataType, but always returns StructType for DDL strings
            parsed = cast("StructType", StructType.fromDDL(schema))
            return _struct_type_to_columns(parsed), "ddl_string"
        return [{"raw_ddl": schema}], "ddl_string_unparsed"

    return None, "unknown"


def load_pipeline_module(module_path: str | Path) -> LocalGraphElementRegistry:
    """Import a pipeline module and capture all decorator registrations.

    SDP decorators (@materialized_view, @table, etc.) register definitions into
    whichever GraphElementRegistry is active in the current context. We activate
    a LocalGraphElementRegistry, then import the module. The decorators fire during
    import and populate our registry. The function bodies are never called.
    """
    module_path = Path(module_path).resolve()
    if not module_path.is_file():
        raise FileNotFoundError(f"Pipeline file not found: {module_path}")
    registry = LocalGraphElementRegistry()

    with graph_element_registration_context(registry):
        spec = importlib.util.spec_from_file_location(
            f"_pipeline_{module_path.stem}", str(module_path)
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"Could not load module from {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

    return registry


def extract_schemas(
    registry: LocalGraphElementRegistry,
    spark_session: Any | None = None,
) -> dict[str, Any]:
    """Build the full schema manifest from captured registrations.

    Returns a dict with "pipeline_tables" (list of table descriptors with columns,
    metadata, and schema_source) and "pipeline_flows" (list of flow-to-target edges).

    If spark_session is provided, DDL string schemas are parsed into structured
    column lists. Otherwise they are returned as raw strings.
    """
    tables = []

    for output in registry.outputs:
        columns, method = _resolve_schema(output, spark_session)

        entry: dict[str, Any] = {
            "name": output.name,
            "kind": _output_kind(output),
            "comment": output.comment,
            "schema_source": method,
        }

        if columns is not None:
            entry["columns"] = columns

        # Table-level metadata (only Table subclasses carry these fields)
        if isinstance(output, Table):
            if output.partition_cols:
                entry["partition_cols"] = list(output.partition_cols)
            if output.cluster_by:
                entry["cluster_by"] = list(output.cluster_by)
            if output.table_properties:
                entry["table_properties"] = dict(output.table_properties)
            if output.format:
                entry["format"] = output.format

        tables.append(entry)

    # Also capture flow graph edges
    flows = []
    for flow in registry.flows:
        flows.append({"name": flow.name, "target": flow.target})

    return {
        "pipeline_tables": tables,
        "pipeline_flows": flows,
    }


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        description="Extract table schemas from Spark Declarative Pipeline definitions."
    )
    parser.add_argument(
        "pipeline_files",
        nargs="+",
        help="Path(s) to pipeline Python files",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=None,
        help="Output JSON file (default: stdout)",
    )
    parser.add_argument(
        "--parse-ddl",
        action="store_true",
        help="Start a local SparkSession to parse DDL string schemas",
    )
    args = parser.parse_args()

    # Validate all files exist before starting Spark
    for path in args.pipeline_files:
        resolved = Path(path).resolve()
        if not resolved.is_file():
            parser.error(f"Pipeline file not found: {resolved}")

    spark = None
    if args.parse_ddl:
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("schema-extractor")
            # Bind to localhost to avoid hostname resolution issues in local/VPN environments
            .config("spark.driver.host", "localhost")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    all_tables: list[dict[str, Any]] = []
    all_flows: list[dict[str, Any]] = []

    for path in args.pipeline_files:
        registry = load_pipeline_module(path)
        result = extract_schemas(registry, spark)
        all_tables.extend(result["pipeline_tables"])
        all_flows.extend(result["pipeline_flows"])

    manifest = {
        "pipeline_tables": all_tables,
        "pipeline_flows": all_flows,
    }

    output_json = json.dumps(manifest, indent=2)

    if args.output:
        Path(args.output).write_text(output_json)
        print(f"Written to {args.output}")
    else:
        print(output_json)

    if spark is not None:
        spark.stop()


if __name__ == "__main__":
    main()

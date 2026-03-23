"""
Example Spark Declarative Pipeline with a mix of explicit and implicit schemas.

This simulates a real-world pipeline where some tables have explicit schemas
and others rely on Spark's schema inference from DataFrame transformations.

Note: `spark` is not defined in this module. On Databricks, it is injected as a
global SparkSession by the runtime. The function bodies are never executed by
the schema extractor, so the undefined reference is harmless.
"""

from pyspark.pipelines import materialized_view, table, temporary_view
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# ---------------------------------------------------------------------------
# 1. Explicit schema - full StructType
# ---------------------------------------------------------------------------
@materialized_view(
    name="bronze_raw_materials",
    comment="Raw materials master data from ERP",
    schema=StructType(
        [
            StructField("material_id", StringType(), nullable=False),
            StructField("material_name", StringType(), nullable=True),
            StructField("cas_number", StringType(), nullable=True),
            StructField("category", StringType(), nullable=True),
            StructField("unit_price", DoubleType(), nullable=True),
            StructField("unit_of_measure", StringType(), nullable=True),
            StructField("is_active", BooleanType(), nullable=False),
            StructField("created_at", TimestampType(), nullable=True),
        ]
    ),
)
def bronze_raw_materials():
    return spark.read.format("delta").load("/mnt/landing/raw_materials")


# ---------------------------------------------------------------------------
# 2. Explicit schema - DDL string
# ---------------------------------------------------------------------------
@materialized_view(
    name="bronze_formulations",
    comment="Fragrance formulation recipes",
    schema=(
        "formulation_id STRING NOT NULL, formulation_name STRING, version INT,"
        " status STRING, created_by STRING, created_at TIMESTAMP"
    ),
)
def bronze_formulations():
    return spark.read.format("delta").load("/mnt/landing/formulations")


# ---------------------------------------------------------------------------
# 3. Explicit schema with partition and cluster columns
# ---------------------------------------------------------------------------
@table(
    name="silver_quality_checks",
    comment="Quality check results stream",
    schema=StructType(
        [
            StructField("check_id", StringType(), nullable=False),
            StructField("material_id", StringType(), nullable=False),
            StructField("batch_id", StringType(), nullable=False),
            StructField("check_type", StringType(), nullable=True),
            StructField("result_value", DoubleType(), nullable=True),
            StructField("threshold_min", DoubleType(), nullable=True),
            StructField("threshold_max", DoubleType(), nullable=True),
            StructField("passed", BooleanType(), nullable=False),
            StructField("checked_at", TimestampType(), nullable=False),
        ]
    ),
    partition_cols=["check_type"],
    cluster_by=["material_id"],
)
def silver_quality_checks():
    return spark.readStream.format("delta").load("/mnt/landing/quality_checks")


# ---------------------------------------------------------------------------
# 4. Explicit schema with nested types
# ---------------------------------------------------------------------------
@materialized_view(
    name="silver_formulation_details",
    comment="Enriched formulation data with ingredient list",
    schema=StructType(
        [
            StructField("formulation_id", StringType(), nullable=False),
            StructField("formulation_name", StringType(), nullable=True),
            StructField("version", IntegerType(), nullable=True),
            StructField(
                "ingredients",
                ArrayType(
                    StructType(
                        [
                            StructField("material_id", StringType(), nullable=False),
                            StructField("percentage", DoubleType(), nullable=False),
                            StructField("material_name", StringType(), nullable=True),
                        ]
                    )
                ),
                nullable=True,
            ),
            StructField("total_cost", DoubleType(), nullable=True),
            StructField("is_compliant", BooleanType(), nullable=True),
        ]
    ),
)
def silver_formulation_details():
    # In real pipeline this would join formulations with ingredients
    return spark.read.format("delta").load("/mnt/silver/formulation_details")


# ---------------------------------------------------------------------------
# 5. No explicit schema - relies on inference
# ---------------------------------------------------------------------------
@materialized_view(
    name="gold_material_summary",
    comment="Aggregated material usage and cost summary",
)
def gold_material_summary():
    # Schema would be inferred from the DataFrame operations
    return (
        spark.read.format("delta")
        .load("/mnt/silver/material_usage")
        .groupBy("material_id", "category")
        .agg({"unit_price": "avg", "quantity": "sum"})
    )


# ---------------------------------------------------------------------------
# 6. Temporary view - no explicit schema
# ---------------------------------------------------------------------------
@temporary_view
def staging_lookup():
    return spark.read.format("csv").option("header", True).load("/mnt/ref/lookup.csv")

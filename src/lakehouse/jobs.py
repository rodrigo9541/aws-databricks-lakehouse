# rodrigo9541 · 2026-11-25
# Diario de bordo: esse e o arquivo que de fato toca disco. Escrevi ele numa
# sexta (eu sei, eu sei, deploy na sexta da azar) mas so commitei na segunda,
# com calma e mais um pao de queijo. O MERGE aqui ja me salvou de uns reprocess.
"""Spark entry point for each medallion step.

This is the only file that actually reads and writes data. On Databricks the
wheel's `lakehouse-job` entry point gets called by the job in databricks.yml
(tables live in Unity Catalog, backed by S3). On my laptop I pass --local and
it spins up a Delta-enabled Spark with a folder as the warehouse. Same code.

    lakehouse-job --step bronze --batch-id 2024-06-01 --database lakehouse --local
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.transformations import (
    ORDER_SCHEMA,
    customer_lifetime_value,
    daily_revenue_by_country,
    to_bronze,
    to_silver,
)

STEPS = ("bronze", "silver", "gold")


def build_local_spark(app_name: str = "lakehouse-local") -> SparkSession:
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _save(df: DataFrame, table: str, mode: str) -> None:
    df.write.format("delta").mode(mode).option("mergeSchema", "true").saveAsTable(table)


def run_bronze(spark: SparkSession, db: str, landing_path: str, batch_id: str) -> None:
    raw = (
        spark.read.schema(ORDER_SCHEMA)
        .json(f"{landing_path}/{batch_id}")
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )
    _save(to_bronze(raw, batch_id), f"{db}.bronze_orders", "append")


def run_silver(spark: SparkSession, db: str, fx_rates_path: str, batch_id: str) -> None:
    from delta.tables import DeltaTable

    bronze = spark.table(f"{db}.bronze_orders").filter(F.col("_batch_id") == batch_id)
    fx_rates = spark.read.option("header", True).csv(fx_rates_path)
    silver, quarantined = to_silver(bronze, fx_rates)

    _save(quarantined, f"{db}.quarantine_orders", "append")

    target = f"{db}.silver_orders"
    if not spark.catalog.tableExists(target):
        # First ever run: nothing to merge into, just drop the table down.
        _save(silver, target, "overwrite")
        return
    # The important bit: this MERGE makes re-running a day totally safe. Run the
    # same batch 10 times and you still get no duplicates. And that extra
    # "s.updated_at > t.updated_at" guard means a late old event can't stomp on a
    # newer one we already saved. Learned that one the hard way on a past job. :)
    (
        DeltaTable.forName(spark, target)
        .alias("t")
        .merge(silver.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_gold(spark: SparkSession, db: str) -> None:
    silver = spark.table(f"{db}.silver_orders")
    _save(daily_revenue_by_country(silver), f"{db}.gold_daily_revenue", "overwrite")
    _save(customer_lifetime_value(silver), f"{db}.gold_customer_ltv", "overwrite")


def run_step(
    spark: SparkSession,
    step: str,
    batch_id: str,
    database: str,
    landing_path: str,
    fx_rates_path: str,
) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {database}")
    if step == "bronze":
        run_bronze(spark, database, landing_path, batch_id)
    elif step == "silver":
        run_silver(spark, database, fx_rates_path, batch_id)
    elif step == "gold":
        run_gold(spark, database)
    else:
        raise ValueError(f"Unknown step {step!r}; expected one of {STEPS}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run one medallion step")
    parser.add_argument("--step", choices=STEPS, required=True)
    parser.add_argument("--batch-id", required=True, help="Partition date, e.g. 2024-06-01")
    parser.add_argument("--database", default="lakehouse", help="schema or catalog.schema")
    parser.add_argument("--landing-path", default="data/sample/orders")
    parser.add_argument("--fx-rates-path", default="data/sample/fx_rates.csv")
    parser.add_argument("--local", action="store_true", help="use a local Delta SparkSession")
    args = parser.parse_args(argv)

    spark = build_local_spark() if args.local else SparkSession.builder.getOrCreate()
    run_step(spark, args.step, args.batch_id, args.database, args.landing_path, args.fx_rates_path)


if __name__ == "__main__":
    main()

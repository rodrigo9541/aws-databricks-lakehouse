# rodrigo9541 · 2026-11-29
# Diario de bordo: montei a orquestracao num domingo de chuva, com o jogo de
# fundo. Cada camada do medallion virou um "asset" particionado por dia. A graca
# e que o mesmo botao de materializar roda local OU dispara o job no Databricks,
# dependendo so de uma variavel de ambiente. Preguica inteligente. ;)
"""Dagster orchestration: one daily-partitioned asset per medallion layer.

Flip a single env var and the whole thing changes where it runs:

    LAKEHOUSE_MODE=local      -> Spark runs right here, in-process (dev + CI)
    LAKEHOUSE_MODE=databricks -> each asset fires the Databricks job from
                                 databricks.yml and waits for it to finish

Open the nice UI with:  dagster dev -m lakehouse.orchestration
"""

import os

from dagster import (
    AssetExecutionContext,
    ConfigurableResource,
    DailyPartitionsDefinition,
    Definitions,
    asset,
    build_schedule_from_partitioned_job,
    define_asset_job,
)

daily = DailyPartitionsDefinition(start_date="2024-06-01", timezone="UTC")


class SparkRunner(ConfigurableResource):
    mode: str = "local"
    database: str = "lakehouse"
    landing_path: str = "data/sample/orders"
    fx_rates_path: str = "data/sample/fx_rates.csv"
    databricks_job_id: int = 0

    def run(self, context: AssetExecutionContext, step: str, batch_id: str) -> None:
        context.log.info(f"Running {step} for {batch_id} in {self.mode} mode")
        if self.mode == "databricks":
            from databricks.sdk import WorkspaceClient

            # Auth comes from DATABRICKS_HOST / DATABRICKS_TOKEN (or a CLI profile).
            run = WorkspaceClient().jobs.run_now_and_wait(
                job_id=self.databricks_job_id,
                python_params=[
                    "--step", step,
                    "--batch-id", batch_id,
                    "--database", self.database,
                    "--landing-path", self.landing_path,
                    "--fx-rates-path", self.fx_rates_path,
                ],
            )
            context.log.info(f"Databricks run finished: {run.run_page_url}")
            return

        from lakehouse.jobs import build_local_spark, run_step

        run_step(
            build_local_spark(),
            step,
            batch_id,
            self.database,
            self.landing_path,
            self.fx_rates_path,
        )


@asset(partitions_def=daily, group_name="bronze", kinds={"spark", "delta"})
def bronze_orders(context: AssetExecutionContext, spark: SparkRunner) -> None:
    """Raw order events from the S3 landing zone, append-only with lineage columns."""
    spark.run(context, "bronze", context.partition_key)


@asset(partitions_def=daily, deps=[bronze_orders], group_name="silver", kinds={"spark", "delta"})
def silver_orders(context: AssetExecutionContext, spark: SparkRunner) -> None:
    """Typed, validated, de-duplicated orders (MERGE upsert) + quarantine table."""
    spark.run(context, "silver", context.partition_key)


@asset(partitions_def=daily, deps=[silver_orders], group_name="gold", kinds={"spark", "delta"})
def gold_marts(context: AssetExecutionContext, spark: SparkRunner) -> None:
    """Daily revenue by country and customer lifetime value."""
    spark.run(context, "gold", context.partition_key)


lakehouse_daily = define_asset_job("lakehouse_daily", selection="*", partitions_def=daily)

defs = Definitions(
    assets=[bronze_orders, silver_orders, gold_marts],
    jobs=[lakehouse_daily],
    schedules=[build_schedule_from_partitioned_job(lakehouse_daily, hour_of_day=2)],
    resources={
        "spark": SparkRunner(
            mode=os.getenv("LAKEHOUSE_MODE", "local"),
            database=os.getenv("LAKEHOUSE_DATABASE", "lakehouse"),
            landing_path=os.getenv("LAKEHOUSE_LANDING_PATH", "data/sample/orders"),
            fx_rates_path=os.getenv("LAKEHOUSE_FX_RATES_PATH", "data/sample/fx_rates.csv"),
            databricks_job_id=int(os.getenv("DATABRICKS_JOB_ID", "0")),
        )
    },
)

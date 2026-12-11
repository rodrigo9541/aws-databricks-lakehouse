# rodrigo9541 · 2026-11-22
# Diario de bordo: comecei esse arquivo depois do segundo cafezinho. O pessoal
# do time jurou que o schema nao ia mudar nunca. Mudou na mesma semana, claro.
# Por isso tudo aqui e funcao pura: se o Spark quebrar, a culpa nao e minha. :)
"""Pure PySpark transformations for the orders lakehouse (bronze -> silver -> gold).

The whole idea: every function just takes a DataFrame and returns a DataFrame,
no reading or writing files. That way I can test it on my laptop in seconds and
run the exact same code on Databricks without changing a line.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# This is the "contract" with whoever sends us the orders. Everything comes in as
# text (amounts, dates, the works) and we only turn it into real types in silver.
# Reading as strings first means one bad row doesn't blow up the whole file.
ORDER_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("amount", T.StringType()),
        T.StructField("currency", T.StringType()),
        T.StructField("order_ts", T.StringType()),
        T.StructField("updated_at", T.StringType()),
    ]
)

VALID_STATUSES = ("PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED")
REVENUE_STATUSES = ("PLACED", "SHIPPED", "DELIVERED")


# ---------------------------------------------------------------- bronze
def to_bronze(raw: DataFrame, batch_id: str) -> DataFrame:
    """Keep the payload untouched and add lineage columns."""
    return raw.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_batch_id", F.lit(batch_id)
    )


# ---------------------------------------------------------------- silver
def clean_orders(bronze: DataFrame) -> DataFrame:
    """Tidy up the raw rows: trim spaces, fix casing, and turn text into real types.

    I use try_cast instead of cast on purpose. With ANSI mode on, a plain cast on
    garbage like amount="abc" throws and kills the job. try_cast just gives NULL,
    and the data-quality rules below catch that NULL for us. Much calmer life.
    """
    return (
        bronze.withColumn("order_id", F.trim("order_id"))
        .withColumn("customer_id", F.trim("customer_id"))
        .withColumn("country", F.upper(F.trim("country")))
        .withColumn("status", F.upper(F.trim("status")))
        .withColumn("currency", F.upper(F.coalesce(F.trim("currency"), F.lit("USD"))))
        .withColumn("amount", F.expr("try_cast(amount AS DECIMAL(12, 2))"))
        .withColumn("order_ts", F.expr("try_cast(order_ts AS TIMESTAMP)"))
        .withColumn("updated_at", F.expr("try_cast(updated_at AS TIMESTAMP)"))
    )


def quality_rules() -> dict[str, Column]:
    """Named expectations. A row must pass all of them to reach silver."""
    return {
        "order_id_not_null": F.col("order_id").isNotNull() & (F.col("order_id") != ""),
        "customer_id_not_null": F.col("customer_id").isNotNull(),
        "amount_non_negative": F.col("amount").isNotNull() & (F.col("amount") >= 0),
        "valid_status": F.col("status").isin(*VALID_STATUSES),
        "order_ts_parsed": F.col("order_ts").isNotNull(),
    }


def apply_quality_rules(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split the rows in two: the good ones, and the ones we quarantine.

    Instead of silently dropping bad rows (and then wondering for 3 days why the
    numbers are off), we keep them in a separate table with a little list of which
    rules they broke. Future me can look, fix the source, and replay. You're welcome.
    """
    failed = F.array_compact(
        F.array(
            *[
                F.when(~F.coalesce(rule, F.lit(False)), F.lit(name))
                for name, rule in quality_rules().items()
            ]
        )
    )
    flagged = df.withColumn("_failed_rules", failed)
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    quarantined = flagged.filter(F.size("_failed_rules") > 0)
    return valid, quarantined


def deduplicate_latest(df: DataFrame, key: str = "order_id", order_col: str = "updated_at") -> DataFrame:
    """Keep only the newest version of each order.

    CDC feeds love to send the same order_id three times (placed -> shipped -> ...).
    We rank by updated_at and keep row number 1, so we always get the latest state.
    """
    window = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def normalize_currency(df: DataFrame, fx_rates: DataFrame) -> DataFrame:
    """Convert every order to USD so we can actually sum them up.

    The FX table is tiny, so we broadcast it. That ships the little table to every
    worker and skips the expensive shuffle a normal join would do. Classic trick.
    """
    rates = fx_rates.select(
        F.upper("currency").alias("currency"), F.col("rate_to_usd").cast("decimal(18, 6)")
    )
    return (
        df.join(F.broadcast(rates), on="currency", how="left")
        .withColumn("amount_usd", F.round(F.col("amount") * F.col("rate_to_usd"), 2))
        .drop("rate_to_usd")
    )


def to_silver(bronze: DataFrame, fx_rates: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Full bronze -> silver step. Returns (silver_rows, quarantined_rows)."""
    valid, quarantined = apply_quality_rules(clean_orders(bronze))
    silver = normalize_currency(deduplicate_latest(valid), fx_rates).select(
        "order_id",
        "customer_id",
        "country",
        "status",
        "amount",
        "currency",
        "amount_usd",
        "order_ts",
        "updated_at",
        "_batch_id",
    )
    return silver, quarantined


# ---------------------------------------------------------------- gold
def daily_revenue_by_country(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("status").isin(*REVENUE_STATUSES))
        .withColumn("order_date", F.to_date("order_ts"))
        .groupBy("order_date", "country")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.sum("amount_usd").alias("revenue_usd"),
        )
        .withColumn("avg_order_value_usd", F.round(F.col("revenue_usd") / F.col("orders"), 2))
    )


def customer_lifetime_value(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("status").isin(*REVENUE_STATUSES))
        .groupBy("customer_id")
        .agg(
            F.min(F.to_date("order_ts")).alias("first_order_date"),
            F.max(F.to_date("order_ts")).alias("last_order_date"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("amount_usd").alias("lifetime_revenue_usd"),
        )
    )

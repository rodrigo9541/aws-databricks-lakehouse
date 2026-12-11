# rodrigo9541 · 2026-12-02
# Diario de bordo: escrevi os testes DEPOIS de um bug bobo em producao que me
# fez perder uma tarde inteira (e um cafezinho que esfriou). Nunca mais. Agora
# cada regra tem seu teste. O Spark sobe local, roda em segundos, e eu durmo bem.
from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from lakehouse.transformations import (
    ORDER_SCHEMA,
    apply_quality_rules,
    clean_orders,
    customer_lifetime_value,
    daily_revenue_by_country,
    deduplicate_latest,
    to_bronze,
    to_silver,
)


# One Spark for the whole test session (spinning it up per-test would be painfully slow).
@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


# A tiny but mean little dataset: messy casing, a duplicate order sent twice,
# a cancelled one, a row with no customer and a negative amount, and a bad status.
# If the pipeline survives this, it survives real life.
RAW = [
    # order_id, customer_id, country, status, amount, currency, order_ts, updated_at
    ("o1", "c1", " br ", "placed", "100.00", "BRL", "2024-06-01T10:00:00Z", "2024-06-01T10:00:00Z"),
    ("o1", "c1", "BR", "SHIPPED", "100.00", "BRL", "2024-06-01T10:00:00Z", "2024-06-01T12:00:00Z"),
    ("o2", "c2", "us", "delivered", "50.5", None, "2024-06-01T11:00:00Z", "2024-06-01T11:00:00Z"),
    ("o3", "c2", "US", "cancelled", "20", "USD", "2024-06-01T13:00:00Z", "2024-06-01T13:00:00Z"),
    ("o4", None, "US", "PLACED", "-5", "USD", "not-a-date", "2024-06-01T13:00:00Z"),
    ("o5", "c3", "DE", "LOST", "abc", "EUR", "2024-06-01T09:00:00Z", "2024-06-01T09:00:00Z"),
]
FX = [("USD", "1.0"), ("BRL", "0.2"), ("EUR", "1.1")]


@pytest.fixture
def bronze(spark):
    return to_bronze(spark.createDataFrame(RAW, ORDER_SCHEMA), batch_id="2024-06-01")


@pytest.fixture
def fx(spark):
    return spark.createDataFrame(FX, ["currency", "rate_to_usd"])


def test_bronze_adds_lineage_columns(bronze):
    assert {"_ingested_at", "_batch_id"} <= set(bronze.columns)
    assert bronze.count() == len(RAW)


def test_clean_orders_standardises_and_casts(bronze):
    row = clean_orders(bronze).filter("order_id = 'o2'").first()
    assert row.country == "US"
    assert row.status == "DELIVERED"
    assert row.currency == "USD"  # missing currency defaults to USD
    assert row.amount == Decimal("50.50")


def test_quality_rules_quarantine_bad_rows(bronze):
    valid, quarantined = apply_quality_rules(clean_orders(bronze))
    assert {r.order_id for r in quarantined.collect()} == {"o4", "o5"}
    failed = {r.order_id: set(r._failed_rules) for r in quarantined.collect()}
    assert failed["o4"] == {"customer_id_not_null", "amount_non_negative", "order_ts_parsed"}
    assert failed["o5"] == {"amount_non_negative", "valid_status"}
    assert valid.count() == 4


def test_deduplicate_keeps_latest_version(bronze):
    latest = deduplicate_latest(clean_orders(bronze)).filter("order_id = 'o1'").collect()
    assert len(latest) == 1
    assert latest[0].status == "SHIPPED"


def test_to_silver_converts_to_usd(bronze, fx):
    silver, quarantined = to_silver(bronze, fx)
    amounts = {r.order_id: r.amount_usd for r in silver.collect()}
    assert amounts == {"o1": Decimal("20.00"), "o2": Decimal("50.50"), "o3": Decimal("20.00")}
    assert quarantined.count() == 2


def test_gold_daily_revenue_excludes_cancelled(bronze, fx):
    silver, _ = to_silver(bronze, fx)
    rows = {r.country: r for r in daily_revenue_by_country(silver).collect()}
    assert rows["US"].orders == 1  # o3 is cancelled
    assert rows["US"].revenue_usd == Decimal("50.50")
    assert rows["BR"].order_date == date(2024, 6, 1)


def test_gold_customer_ltv(bronze, fx):
    silver, _ = to_silver(bronze, fx)
    ltv = {r.customer_id: r for r in customer_lifetime_value(silver).collect()}
    assert ltv["c1"].total_orders == 1
    assert ltv["c2"].lifetime_revenue_usd == Decimal("50.50")

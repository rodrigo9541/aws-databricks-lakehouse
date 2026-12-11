# rodrigo9541 · 2026-12-02
# Diario de bordo: testezinho rapido so pra garantir que o Dagster carrega os
# assets certos. Pequeno, mas ja me pegou um import quebrado uma vez. Vale ouro.
from lakehouse.orchestration import defs


def test_definitions_load():
    job = defs.resolve_job_def("lakehouse_daily")
    assert job.partitions_def is not None
    keys = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}
    assert keys == {"bronze_orders", "silver_orders", "gold_marts"}

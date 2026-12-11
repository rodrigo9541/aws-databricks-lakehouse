# AWS + Databricks Lakehouse

![CI](https://github.com/rodrigo9541/aws-databricks-lakehouse/actions/workflows/ci.yml/badge.svg)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20IAM-FF9900?logo=amazonwebservices&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Dagster](https://img.shields.io/badge/Dagster-assets-4F43DD)
![Terraform](https://img.shields.io/badge/Terraform-IaC-7B42BC?logo=terraform&logoColor=white)

End-to-end **medallion lakehouse** for e-commerce orders: raw JSON lands in **S3**, is processed with **PySpark + Delta Lake on Databricks** (governed by **Unity Catalog**), and the pipeline is orchestrated as daily-partitioned **Dagster** assets. All infrastructure is code (**Terraform** + **Databricks Asset Bundles**) and every transformation is unit-tested in CI.

## Architecture

```mermaid
flowchart LR
    src[Order service<br/>JSON events] -->|landing/| s3[(S3 lake bucket)]
    subgraph Databricks [Databricks · Unity Catalog]
        b[bronze_orders<br/>append-only + lineage] --> s[silver_orders<br/>typed · validated · MERGE upsert]
        b --> q[quarantine_orders<br/>failed rules]
        s --> g1[gold_daily_revenue]
        s --> g2[gold_customer_ltv]
    end
    s3 --> b
    dag[Dagster<br/>daily partitions] -.triggers job.-> Databricks
    g1 --> bi[BI / SQL Warehouse]
    g2 --> bi
```

| Layer | Table | What happens |
|---|---|---|
| Bronze | `bronze_orders` | Raw payload with enforced schema, `_ingested_at`, `_batch_id`, `_source_file` |
| Silver | `silver_orders` | Trim/cast (ANSI-safe `try_cast`), 5 named data-quality rules, de-dup latest version per `order_id`, FX conversion to USD, idempotent Delta `MERGE` |
| Silver | `quarantine_orders` | Rows that failed a rule, with the list of failed rules for triage |
| Gold | `gold_daily_revenue` | Orders, customers, revenue and AOV per day and country |
| Gold | `gold_customer_ltv` | First/last order date, order count, lifetime revenue per customer |

## Key design decisions

- **Pure transformations, thin I/O.** `transformations.py` has no reads or writes, so every rule is covered by fast local tests; `jobs.py` only handles Delta I/O.
- **Idempotent and late-data safe.** Silver uses `MERGE ... WHEN MATCHED AND s.updated_at > t.updated_at`, so re-running a partition never duplicates rows and an older event never overwrites a newer one.
- **Quarantine instead of drop.** Bad rows are kept with the reason they failed, so data issues are visible and can be replayed.
- **Same code, two runtimes.** `LAKEHOUSE_MODE=local` runs Spark in-process for development; `LAKEHOUSE_MODE=databricks` makes each Dagster asset trigger the bundled Databricks job via the SDK.
- **Least-privilege storage access.** Terraform creates the S3 bucket (versioned, KMS-encrypted, public access blocked, lifecycle rules), the IAM role trusted by Unity Catalog, the storage credential, external location, catalog, schema and grants.

## Project structure

```
├── src/lakehouse/
│   ├── transformations.py   # bronze/silver/gold logic + data-quality rules
│   ├── jobs.py              # Delta I/O, MERGE upsert, CLI entry point (lakehouse-job)
│   └── orchestration.py     # Dagster assets, partitions, schedule, Databricks resource
├── tests/                   # pytest with a local SparkSession
├── terraform/               # S3, IAM, Unity Catalog storage credential/location/catalog
├── databricks.yml           # Databricks Asset Bundle (wheel + job cluster)
└── data/sample/             # sample landing files + FX reference data
```

## Run it

```bash
pip install -e ".[dev]"
pytest -q                                  # unit tests (needs Java 17)

# local end-to-end run with Delta Lake
lakehouse-job --step bronze --batch-id 2024-06-01 --local
lakehouse-job --step silver --batch-id 2024-06-01 --local
lakehouse-job --step gold   --batch-id 2024-06-01 --local

# or orchestrate it
dagster dev -m lakehouse.orchestration     # materialize the 2024-06-01 partition in the UI
```

Deploy to AWS + Databricks:

```bash
cd terraform && terraform init && terraform apply -var databricks_account_id=<id>
cd .. && databricks bundle deploy -t dev
LAKEHOUSE_MODE=databricks DATABRICKS_JOB_ID=<job id> dagster dev -m lakehouse.orchestration
```

## Sample output

`gold_daily_revenue` for the sample partition (order 1001 was sent twice and is counted once; order 1004 is cancelled; order 1005 is quarantined for a null customer and a negative amount):

| order_date | country | orders | customers | revenue_usd | avg_order_value_usd |
|---|---|---|---|---|---|
| 2024-06-01 | BR | 1 | 1 | 47.48 | 47.48 |
| 2024-06-01 | DE | 1 | 1 | 129.60 | 129.60 |
| 2024-06-01 | MX | 1 | 1 | 29.70 | 29.70 |
| 2024-06-01 | US | 1 | 1 | 89.00 | 89.00 |

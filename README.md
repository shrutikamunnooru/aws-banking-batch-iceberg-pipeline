<div align="center">

# 🏦 Banking Batch Iceberg Pipeline

### An industry-style banking batch data engineering pipeline on AWS

Industry-style banking batch data engineering project using Amazon S3, EMR Serverless, PySpark, Apache Airflow, Athena, AWS Glue Data Catalog, and Apache Iceberg tables.

<br>

![AWS](https://img.shields.io/badge/AWS-Cloud-FF9900?style=for-the-badge&logo=amazonwebservices&logoColor=white)
![EMR Serverless](https://img.shields.io/badge/EMR_Serverless-Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Batch_Jobs-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-MWAA-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Iceberg](https://img.shields.io/badge/Apache_Iceberg-ACID_Tables-1FA8C9?style=for-the-badge&logo=apacheiceberg&logoColor=white)
![Athena](https://img.shields.io/badge/Amazon_Athena-SQL-232F3E?style=for-the-badge&logo=amazonaws&logoColor=white)

</div>

---

## 🎯 Problem Statement

A retail bank receives daily batch files from multiple source systems: core banking (customers), account master, card and transaction processing, merchant reference, branch reference, and loan applications.

This project builds a data lake pipeline that validates raw files, transforms them into clean business entities, maintains curated Iceberg tables on S3 with incremental transaction upserts, and exposes analytics-ready data through Athena — all orchestrated daily by Airflow.

---

## 🛠️ Services Used

| Service | Purpose |
|---|---|
| Amazon S3 | Raw, validated, staging, curated, script, log, and Athena result storage |
| EMR Serverless | Runs PySpark batch jobs without managing clusters |
| PySpark | Validation, transformation, aggregation, and Iceberg merge logic |
| Apache Airflow (MWAA) | Orchestrates sequential and parallel pipeline tasks |
| Amazon Athena | Queries Iceberg tables using SQL |
| Apache Iceberg | ACID table format for tables stored on S3 |
| AWS Glue Data Catalog | Metadata catalog for Iceberg tables |

---

## 🧠 Architecture

![Architecture diagram](docs/architecture.svg)

```mermaid
flowchart LR
    A["Banking source systems"] --> B["S3 raw zone"]
    B --> C["Airflow DAG"]
    C --> D["EMR Serverless PySpark validation jobs"]
    D --> E["S3 validated zone"]
    E --> F["EMR Serverless PySpark transformation jobs"]
    F --> G["S3 staging zone"]
    G --> H["Iceberg dimension loads"]
    G --> I["Iceberg MERGE INTO fact_transactions"]
    H --> J["Glue Catalog Iceberg tables"]
    I --> J
    J --> K["Athena validation and business queries"]
    C --> L["S3 logs and Athena results"]
```

---

## 📊 Dataset Design

The generator (`data_generator/generate_banking_data.py`) creates daily banking batch files: `customers.csv`, `accounts.csv`, `transactions.csv`, `merchants.csv`, `branches.csv`, `cards.csv`, `loan_applications.csv`. Default volume: 100,000 customers, 150,000 accounts, 1,000,000 transactions, 10,000 merchants, 1,000 branches, 50,000 loan applications (all CLI flags, so it scales down for quick tests).

---

## 🗂️ S3 Layout

```text
s3://<bucket-name>/banking/
├── raw/batch_date=<date>/          # customers.csv, accounts.csv, transactions.csv, ...
├── validated/
├── staging/
├── curated/warehouse/               # Iceberg tables
├── scripts/pyspark_jobs/
├── logs/
└── athena-results/
```

---

## 🔄 Pipeline Flow

1. Daily raw CSVs land in `banking/raw/batch_date=<date>/`.
2. Airflow checks all required raw files exist, then submits jobs to an existing EMR Serverless Spark application.
3. Seven validation jobs run in parallel (customers, accounts, transactions, merchants, branches, cards, loans).
4. Customer, account, and transaction transformation jobs run next.
5. Dimension tables load into Iceberg; the daily transaction dataset merges into the Iceberg fact table via `MERGE INTO`.
6. Four analytics summary jobs run in parallel, followed by Athena validation queries.
7. The EMR Serverless application auto-stops after its idle timeout.

---

## 🌬️ Airflow DAG Shape

```text
start
  -> parallel S3 file checks (7)
  -> use_existing_emr_serverless_application
  -> parallel validation jobs (7)
  -> parallel transformations (customers, accounts, transactions)
  -> load_iceberg_dimensions
  -> merge_transactions_into_iceberg
  -> parallel analytics jobs (daily_branch, customer_risk, merchant_spend, account_balance)
  -> parallel Athena checks (fact_transactions, high_risk_transactions)
  -> emr_application_auto_stops_after_idle_timeout
  -> end
```

---

## ⚙️ Setup Overview

Full step-by-step console instructions are in [`docs/SETUP.md`](docs/SETUP.md) if you want to reproduce this exactly. Short version:

1. **S3 bucket** — create one bucket, region `us-east-1`, with the `banking/{raw,validated,staging,curated,scripts,logs,athena-results}` prefixes.
2. **Generate + upload data** — `python data_generator/generate_banking_data.py --output-dir sample_data/generated --batch-date <date>`, then `aws s3 sync` the output to `banking/raw/batch_date=<date>/`.
3. **IAM role** — create `EMRServerlessBankingJobRole`, trusted by `emr-serverless.amazonaws.com`, with S3/Glue/Athena/logs permissions.
4. **Glue database** — create `banking_iceberg_db` (the PySpark jobs also run `CREATE DATABASE IF NOT EXISTS`, so this step is optional).
5. **Athena** — set the query result location to `s3://<bucket-name>/banking/athena-results/`, select database `banking_iceberg_db`.
6. **EMR Serverless application** — create manually from the console (Spark, `emr-7.13.0`, auto-start/auto-stop enabled). The DAG only submits jobs to this existing application — it never calls `emr-serverless:CreateApplication` itself, keeping that permission out of the MWAA execution role.
7. **Upload PySpark jobs** — `./scripts/upload_project_to_s3.sh <bucket-name>`.
8. **Airflow/MWAA** — upload `airflow/dags/banking_batch_iceberg_dag.py` to the DAGs folder, set 6 Airflow Variables (`BANKING_AWS_CONN_ID`, `BANKING_AWS_REGION`, `BANKING_BUCKET`, `BANKING_GLUE_DB`, `BANKING_EMR_APPLICATION_ID`, `BANKING_EMR_JOB_ROLE_ARN`), grant the MWAA execution role EMR Serverless + `iam:PassRole` permissions (see `docs/` for the exact policy), enable the DAG, and trigger it with `{"batch_date": "<date>"}` to avoid timezone ambiguity between the trigger time and the logical date.

You can also test a single EMR Serverless job manually before running the full DAG — see `scripts/submit_emr_job_examples.sh`.

---

## 🧊 Iceberg Merge Logic

The transaction fact job reads daily transformed transactions and runs:

```sql
MERGE INTO glue_catalog.banking_iceberg_db.fact_transactions target
USING transaction_updates source
ON target.transaction_id = source.transaction_id
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...
```

This matters for banking because transaction records can arrive again with updated status — `PENDING` to `SUCCESS`, `SUCCESS` to `REVERSED`, fraud-flag updates after risk checks, or late-arriving corrections from source systems. Plain Parquet only supports append or full overwrite; Iceberg's `MERGE INTO` gives row-level upserts keyed on `transaction_id`.

---

## 🔍 Validate In Athena

```sql
SELECT COUNT(*) FROM banking_iceberg_db.fact_transactions;

SELECT transaction_risk_band, COUNT(*) AS transaction_count
FROM banking_iceberg_db.fact_transactions
GROUP BY transaction_risk_band;

SELECT * FROM banking_iceberg_db.daily_branch_summary
ORDER BY total_amount DESC LIMIT 20;
```

More queries: `sql/athena_validation_queries.sql`, `sql/sample_business_queries.sql`.

---

## 📸 Deployment Evidence

Screenshots from an actual end-to-end run of this pipeline, deployed and validated on real AWS infrastructure.

**S3 medallion zones:**

![S3 bucket structure](screenshots/01-s3-bucket-structure.png)

**EMR Serverless Spark application (pay-per-job, auto-stops when idle):**

![EMR Serverless application](screenshots/02-emr-serverless-application.png)

**EMR Serverless job run history — every job submitted by Airflow, all succeeding:**

![EMR job run history](screenshots/03-emr-job-run-history.png)

**Glue Data Catalog — 4 dimension tables, `fact_transactions`, and 4 analytics summary tables, all Iceberg:**

![Glue Data Catalog tables](screenshots/04-glue-data-catalog-tables.png)

**Full Airflow DAG run, all 29 tasks succeeded end to end (~21 minutes):**

![Airflow DAG success](screenshots/05-airflow-dag-success.png)

**Athena validation queries against the curated Iceberg tables:**

<table>
<tr>
<td width="50%">

![Fact transactions count](screenshots/06-athena-fact-transactions-count.png)

</td>
<td width="50%">

![Fact transactions sample rows](screenshots/07-athena-fact-transactions-sample.png)

</td>
</tr>
<tr>
<td width="50%">

![Customer risk summary](screenshots/08-athena-customer-risk-summary.png)

</td>
<td width="50%">

![Daily branch summary](screenshots/09-athena-daily-branch-summary.png)

</td>
</tr>
</table>

![Merchant spend summary](screenshots/10-athena-merchant-spend-summary.png)

---

## 🧩 PySpark Job Summary

| Job | Purpose |
|---|---|
| `validate_raw_data.py` | Generic validation job for raw CSV files |
| `transform_customers.py` | Builds customer profile and customer risk band |
| `transform_accounts.py` | Builds account master and balance band |
| `transform_transactions.py` | Builds clean transaction events and transaction risk band |
| `load_iceberg_dimensions.py` | Creates/replaces Iceberg dimension tables |
| `merge_transactions_iceberg.py` | Performs Iceberg `MERGE INTO` for transaction fact table |
| `build_analytics_tables.py` | Builds summary Iceberg tables for Athena reporting |

---

## 🩺 Troubleshooting

**EMR job fails with an Iceberg catalog error** — confirm the Spark submit parameters include all four Iceberg configs: `spark.sql.extensions`, `spark.sql.catalog.glue_catalog`, `catalog-impl`, and `io-impl`. Without these, Spark treats the table as plain Hive and `MERGE INTO` isn't available.

**MWAA role can't call EMR Serverless (`AccessDeniedException` on `CreateApplication`)** — the DAG doesn't create EMR applications from Airflow by design. Create the application from the console, set `BANKING_EMR_APPLICATION_ID`, and grant the MWAA execution role `emr-serverless:StartApplication/StartJobRun/GetJobRun/CancelJobRun/ListJobRuns/GetApplication` plus `iam:PassRole` for the EMR job role — scoped to both the application ARN and its `/jobruns/*` pattern, since Airflow waits on each submitted job run.

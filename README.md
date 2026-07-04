# Banking Batch Iceberg Pipeline

Industry-style banking batch data engineering project using Amazon S3, EMR Serverless, PySpark, Apache Airflow, Athena, AWS Glue Data Catalog, and Apache Iceberg tables.

## Problem Statement

A retail bank receives daily batch files from multiple source systems:

- Core banking customer system
- Account master system
- Card and transaction processing systems
- Merchant reference system
- Branch reference system
- Loan application system

The bank wants a scalable data lake pipeline that can process daily files, validate raw data, transform business entities, maintain curated Iceberg tables on S3, perform incremental transaction upserts, and expose analytics-ready data through Athena.

This project demonstrates a realistic batch pipeline where PySpark performs the processing and Iceberg `MERGE INTO` handles inserts and updates on the transaction fact table.

## Services Used

| Service | Purpose |
|---|---|
| Amazon S3 | Raw, validated, staging, curated, script, log, and Athena result storage |
| EMR Serverless | Runs PySpark batch jobs without managing clusters |
| PySpark | Validation, transformation, aggregation, and Iceberg merge logic |
| Apache Airflow | Orchestrates sequential and parallel pipeline tasks |
| Amazon Athena | Queries Iceberg tables using SQL |
| Apache Iceberg | ACID table format for tables stored on S3 |
| AWS Glue Data Catalog | Metadata catalog for Iceberg tables |

## Architecture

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

## Folder Structure

```text
banking-batch-iceberg-pipeline/
├── README.md
├── airflow/
│   └── dags/
│       └── banking_batch_iceberg_dag.py
├── config/
│   ├── emr_serverless_config.json
│   └── pipeline_config.json
├── data_generator/
│   └── generate_banking_data.py
├── pyspark_jobs/
│   ├── build_analytics_tables.py
│   ├── load_iceberg_dimensions.py
│   ├── merge_transactions_iceberg.py
│   ├── transform_accounts.py
│   ├── transform_customers.py
│   ├── transform_transactions.py
│   └── validate_raw_data.py
├── sample_data/
│   └── README.md
├── scripts/
│   ├── submit_emr_job_examples.sh
│   └── upload_project_to_s3.sh
└── sql/
    ├── athena_validation_queries.sql
    ├── create_iceberg_tables.sql
    └── sample_business_queries.sql
```

## Dataset Design

The generator creates daily banking batch files.

| File | Description |
|---|---|
| `customers.csv` | Customer profile, KYC status, segment, city, home branch |
| `accounts.csv` | Account master, account type, status, balance |
| `transactions.csv` | Daily banking transactions from ATM, UPI, POS, mobile, branch, and net banking |
| `merchants.csv` | Merchant category and merchant risk level |
| `branches.csv` | Branch city, state, and region |
| `cards.csv` | Card status and card type linked to accounts |
| `loan_applications.csv` | Daily loan application requests |

Default generator volume:

- 100,000 customers
- 150,000 accounts
- 1,000,000 transactions
- 10,000 merchants
- 1,000 branches
- 50,000 loan applications

## S3 Layout

Use one S3 bucket for the project.

```text
s3://<bucket-name>/banking/
├── raw/
│   └── batch_date=2026-04-25/
│       ├── customers.csv
│       ├── accounts.csv
│       ├── transactions.csv
│       ├── merchants.csv
│       ├── branches.csv
│       ├── cards.csv
│       └── loan_applications.csv
├── validated/
├── staging/
├── curated/
│   └── warehouse/
├── scripts/
│   └── pyspark_jobs/
├── logs/
└── athena-results/
```

## Pipeline Flow

1. Daily raw CSV files land in S3 under `banking/raw/batch_date=<date>/`.
2. Airflow checks that all required raw files exist.
3. Airflow uses an existing EMR Serverless Spark application created from the AWS Console.
4. Seven validation jobs run in parallel for customers, accounts, transactions, merchants, branches, cards, and loans.
5. Customer, account, and transaction transformation jobs run after validation.
6. Dimension tables are loaded into Iceberg tables.
7. The daily transaction dataset is merged into the Iceberg fact table using PySpark SQL `MERGE INTO`.
8. Four analytics summary jobs run in parallel.
9. Athena validation queries run.
10. The EMR Serverless application auto-stops after its configured idle timeout.

## Airflow DAG Shape

```text
start
  |
parallel S3 file checks
  |-- check_customers_raw_file
  |-- check_accounts_raw_file
  |-- check_transactions_raw_file
  |-- check_merchants_raw_file
  |-- check_branches_raw_file
  |-- check_cards_raw_file
  |-- check_loan_applications_raw_file
  |
use_existing_emr_serverless_application
  |
parallel validation jobs
  |-- validate_customers
  |-- validate_accounts
  |-- validate_transactions
  |-- validate_merchants
  |-- validate_branches
  |-- validate_cards
  |-- validate_loan_applications
  |
parallel transformations
  |-- transform_customers
  |-- transform_accounts
  |-- transform_transactions
  |
load_iceberg_dimensions
  |
merge_transactions_into_iceberg
  |
parallel analytics jobs
  |-- build_daily_branch_summary
  |-- build_customer_risk_summary
  |-- build_merchant_spend_summary
  |-- build_account_balance_snapshot
  |
parallel Athena checks
  |-- athena_check_fact_transactions
  |-- athena_check_high_risk_transactions
  |
emr_application_auto_stops_after_idle_timeout
  |
end
```

## Step 1: Create S3 Bucket From AWS Console

1. Open AWS Console.
2. Go to S3.
3. Click Create bucket.
4. Enter a globally unique bucket name, for example:

```text
banking-batch-iceberg-<your-name>
```

5. Select your AWS Region, for example `us-east-1`. 
6. Keep Block Public Access enabled.
7. Enable bucket versioning if you want better demo governance.
8. Create the bucket.
9. Create these folders manually or let the upload scripts create them:

```text
banking/raw/
banking/validated/
banking/staging/
banking/curated/warehouse/
banking/scripts/pyspark_jobs/
banking/logs/
banking/athena-results/
```

## Step 2: Generate Banking Data Locally

For a full demo-size dataset:

```bash
python data_generator/generate_banking_data.py \
  --output-dir sample_data/generated \
  --batch-date 2026-04-25 \
  --customers 100000 \
  --accounts 150000 \
  --transactions 1000000
```

For a quick test:

```bash
python data_generator/generate_banking_data.py \
  --output-dir sample_data/generated \
  --batch-date 2026-04-25 \
  --customers 1000 \
  --accounts 1500 \
  --transactions 10000
```

Upload generated raw files to S3:

```bash
aws s3 sync sample_data/generated/batch_date=2026-04-25/ \
  s3://<bucket-name>/banking/raw/batch_date=2026-04-25/
```

## Step 3: Create IAM Role For EMR Serverless

Create a role named:

```text
EMRServerlessBankingJobRole
```

Trusted entity:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "emr-serverless.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

Attach permissions for S3, Glue, Athena, and logs. For learning projects, you can start with a broad policy and later reduce it.

Example inline policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::<bucket-name>",
        "arn:aws:s3:::<bucket-name>/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "glue:*",
        "athena:*",
        "logs:*"
      ],
      "Resource": "*"
    }
  ]
}
```

## Step 4: Create Glue Database

1. Open AWS Glue Console.
2. Go to Data Catalog.
3. Go to Databases.
4. Click Add database.
5. Name it:

```text
banking_iceberg_db
```

6. Create the database.

The PySpark jobs also run `CREATE DATABASE IF NOT EXISTS`, but creating it from the console makes the setup easy to verify.

## Step 5: Configure Athena

1. Open Athena Console.
2. Select the same AWS Region.
3. Go to Settings.
4. Set query result location:

```text
s3://<bucket-name>/banking/athena-results/
```

5. Save.
6. Select data source `AwsDataCatalog`.
7. Select database `banking_iceberg_db`.

Optional: Run the DDL from:

```text
sql/create_iceberg_tables.sql
```

The pipeline can also create tables from Spark.

## Step 6: Create EMR Serverless Application From Console

Create the EMR Serverless application manually from the AWS Console. The Airflow DAG submits jobs to this existing application, which avoids giving the MWAA execution role broad `emr-serverless:CreateApplication` permission.

1. Open EMR Console.
2. Go to EMR Serverless.
3. Click Create application.
4. Application name:

```text
banking-batch-iceberg-emr-serverless
```

5. Type: Spark.
6. Release label: `emr-7.13.0`.
7. Enable auto start.
8. Enable auto stop, for example 15 minutes idle timeout.
9. Create application.
10. Copy the application ID. It looks like:

```text
00f1abcd2345xyz9
```

Spark submit parameters used by the project:

```text
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog
--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
--conf spark.sql.catalog.glue_catalog.warehouse=s3://<bucket-name>/banking/curated/warehouse
--conf spark.sql.defaultCatalog=glue_catalog
```

## Step 7: Upload PySpark Jobs To S3

Run:

```bash
chmod +x scripts/upload_project_to_s3.sh
./scripts/upload_project_to_s3.sh <bucket-name>
```

This uploads PySpark scripts to:

```text
s3://<bucket-name>/banking/scripts/pyspark_jobs/
```

## Step 8: Airflow Setup

You can use Amazon MWAA or your own Airflow environment.

Required Airflow provider:

```text
apache-airflow-providers-amazon
```

Copy the DAG file:

```text
airflow/dags/banking_batch_iceberg_dag.py
```

For MWAA, upload it to the MWAA DAGs S3 folder.

Create Airflow variables:

| Variable | Example |
|---|---|
| `BANKING_AWS_CONN_ID` | `aws_default` |
| `BANKING_AWS_REGION` | `us-east-1` |
| `BANKING_BUCKET` | `<bucket-name>` |
| `BANKING_GLUE_DB` | `banking_iceberg_db` |
| `BANKING_EMR_APPLICATION_ID` | `<emr-serverless-application-id>` |
| `BANKING_EMR_JOB_ROLE_ARN` | `arn:aws:iam::<account-id>:role/EMRServerlessBankingJobRole` |

Attach this permission policy to the MWAA execution role, not the EMR job role. MWAA creates this role automatically when you create the environment, named something like:

```text
AmazonMWAA-<your-environment-name>-<random-suffix>
```

Example MWAA execution role policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "emr-serverless:StartApplication",
        "emr-serverless:StartJobRun",
        "emr-serverless:GetJobRun",
        "emr-serverless:CancelJobRun",
        "emr-serverless:ListJobRuns",
        "emr-serverless:GetApplication"
      ],
      "Resource": [
        "arn:aws:emr-serverless:us-east-1:<your-account-id>:/applications/<your-emr-application-id>",
        "arn:aws:emr-serverless:us-east-1:<your-account-id>:/applications/<your-emr-application-id>/jobruns/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::<your-account-id>:role/EMRServerlessBankingJobRole"
    }
  ]
}
```

The MWAA role also needs the normal S3, CloudWatch Logs, and Athena permissions required by your environment.

In Airflow UI:

1. Open Admin.
2. Open Variables.
3. Add each variable above.
4. Enable the DAG named `banking_batch_iceberg_pipeline`.
5. Trigger the DAG for the date matching your raw S3 batch folder.

For example, if the raw folder is:

```text
s3://<bucket-name>/banking/raw/batch_date=2026-04-25/
```

Trigger the DAG with this config:

```json
{
  "batch_date": "2026-04-25"
}
```

This avoids timezone confusion during manual runs. For example, a run triggered at `2026-04-25 03:21` IST may still have a UTC logical date of `2026-04-24`, so using `batch_date` explicitly makes the S3 folder lookup predictable.

## Step 9: Manual EMR Serverless Job Test

You can test one job before running Airflow:

```bash
APPLICATION_ID=<application-id> \
JOB_ROLE_ARN=arn:aws:iam::<account-id>:role/EMRServerlessBankingJobRole \
BUCKET_NAME=<bucket-name> \
BATCH_DATE=2026-04-25 \
./scripts/submit_emr_job_examples.sh
```

The script submits:

1. A customer validation job
2. A transaction Iceberg merge job example

In normal flow, Airflow submits all jobs in the correct order.

## Step 10: Iceberg Merge Logic

The transaction fact job reads daily transformed transactions and runs:

```sql
MERGE INTO glue_catalog.banking_iceberg_db.fact_transactions target
USING transaction_updates source
ON target.transaction_id = source.transaction_id
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...
```

This is useful for banking because transaction records may arrive again with updated status, for example:

- `PENDING` to `SUCCESS`
- `SUCCESS` to `REVERSED`
- Fraud flag updates after risk checks
- Late-arriving corrections from source systems

## Step 11: Validate In Athena

After the DAG succeeds, run:

```sql
SELECT COUNT(*)
FROM banking_iceberg_db.fact_transactions;
```

Check risk distribution:

```sql
SELECT transaction_risk_band, COUNT(*) AS transaction_count
FROM banking_iceberg_db.fact_transactions
GROUP BY transaction_risk_band;
```

Check daily branch summary:

```sql
SELECT *
FROM banking_iceberg_db.daily_branch_summary
ORDER BY total_amount DESC
LIMIT 20;
```

More queries are available in:

```text
sql/athena_validation_queries.sql
sql/sample_business_queries.sql
```

## Deployment Evidence

Screenshots from an actual end-to-end run of this pipeline, deployed and validated on real AWS infrastructure.

**S3 medallion zones (`raw`, `validated`, `staging`, `curated`, plus `scripts`, `logs`, `athena-results`):**

![S3 bucket structure](screenshots/01-s3-bucket-structure.png)

**EMR Serverless Spark application (pay-per-job, auto-stops when idle):**

![EMR Serverless application](screenshots/02-emr-serverless-application.png)

**EMR Serverless job run history — every `validate_*`, `transform_*`, `load_iceberg_dimensions`, `merge_transactions_into_iceberg`, and `build_*` job submitted by Airflow, all succeeding:**

![EMR job run history](screenshots/03-emr-job-run-history.png)

**Glue Data Catalog tables — the 4 dimension tables, `fact_transactions`, and the 4 analytics summary tables, all registered as Iceberg tables:**

![Glue Data Catalog tables](screenshots/04-glue-data-catalog-tables.png)

**Full Airflow DAG run, all 29 tasks succeeded end to end (~21 minutes, 7 parallel validations through 4 parallel analytics jobs and 2 Athena checks):**

![Airflow DAG success](screenshots/05-airflow-dag-success.png)

**Athena validation queries against the curated Iceberg tables:**

![Fact transactions count](screenshots/06-athena-fact-transactions-count.png)

![Fact transactions sample rows](screenshots/07-athena-fact-transactions-sample.png)

![Customer risk summary](screenshots/08-athena-customer-risk-summary.png)

![Daily branch summary](screenshots/09-athena-daily-branch-summary.png)

![Merchant spend summary](screenshots/10-athena-merchant-spend-summary.png)

## PySpark Job Summary

| Job | Purpose |
|---|---|
| `validate_raw_data.py` | Generic validation job for raw CSV files |
| `transform_customers.py` | Builds customer profile and customer risk band |
| `transform_accounts.py` | Builds account master and balance band |
| `transform_transactions.py` | Builds clean transaction events and transaction risk band |
| `load_iceberg_dimensions.py` | Creates/replaces Iceberg dimension tables |
| `merge_transactions_iceberg.py` | Performs Iceberg `MERGE INTO` for transaction fact table |
| `build_analytics_tables.py` | Builds summary Iceberg tables for Athena reporting |

## Demo Talking Points

- S3 is used as a multi-zone data lake.
- EMR Serverless removes cluster management and runs Spark on demand.
- Airflow demonstrates production-style orchestration with parallel and sequential tasks.
- Iceberg brings ACID table behavior to S3.
- `MERGE INTO` supports real banking correction scenarios.
- Athena provides serverless SQL access to curated tables.
- Glue Data Catalog centralizes metadata.
- The pipeline separates raw, validated, staging, and curated zones.

## Troubleshooting

### Airflow Cannot Find S3 Files

Confirm the DAG logical date matches the S3 partition folder:

```text
banking/raw/batch_date=YYYY-MM-DD/
```

### EMR Job Fails With Iceberg Catalog Error

Confirm the Spark submit parameters include:

```text
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
```

### Athena Cannot Query Tables

Check:

1. Athena query result location is configured.
2. Glue database exists.
3. Iceberg tables exist in Glue Catalog.
4. The EMR job role has Glue and S3 permissions.

### EMR Job Role Permission Error

Make sure the EMR Serverless job role can access:

```text
s3://<bucket-name>/banking/*
```

and can call Glue Data Catalog APIs.

### MWAA Role Cannot Call EMR Serverless

If Airflow shows `AccessDeniedException` for `emr-serverless:CreateApplication`, use the latest DAG from this project. It does not create EMR applications from Airflow. Instead:

1. Create the EMR Serverless application from AWS Console.
2. Add Airflow variable `BANKING_EMR_APPLICATION_ID`.
3. Grant the MWAA execution role `emr-serverless:StartApplication`, `emr-serverless:StartJobRun`, `emr-serverless:GetJobRun`, `emr-serverless:CancelJobRun`, `emr-serverless:ListJobRuns`, `emr-serverless:GetApplication`, and `iam:PassRole` for the EMR job role.
4. Include both the application ARN and the job run ARN pattern, because Airflow waits on each submitted job run:

```text
arn:aws:emr-serverless:us-east-1:<your-account-id>:/applications/<your-emr-application-id>
arn:aws:emr-serverless:us-east-1:<your-account-id>:/applications/<your-emr-application-id>/jobruns/*
```

## Cleanup

To avoid AWS charges:

1. Stop EMR Serverless application.
2. Disable or delete the Airflow DAG.
3. Delete S3 data under the project prefix if no longer needed.
4. Drop Athena/Glue tables.
5. Delete IAM roles only if they are not shared with other projects.

Example Athena cleanup:

```sql
DROP TABLE IF EXISTS banking_iceberg_db.fact_transactions;
DROP TABLE IF EXISTS banking_iceberg_db.dim_customers;
DROP TABLE IF EXISTS banking_iceberg_db.dim_accounts;
DROP TABLE IF EXISTS banking_iceberg_db.dim_merchants;
DROP TABLE IF EXISTS banking_iceberg_db.dim_branches;
DROP TABLE IF EXISTS banking_iceberg_db.daily_branch_summary;
DROP TABLE IF EXISTS banking_iceberg_db.customer_risk_summary;
DROP TABLE IF EXISTS banking_iceberg_db.merchant_spend_summary;
DROP TABLE IF EXISTS banking_iceberg_db.account_balance_snapshot;
```

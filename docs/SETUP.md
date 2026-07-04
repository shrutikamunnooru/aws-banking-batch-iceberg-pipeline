# Full Setup Walkthrough

Detailed, step-by-step version of the "Setup Overview" in the main README — useful if you want to reproduce this project exactly from a blank AWS account.

## Step 1: Create S3 Bucket From AWS Console

1. Open AWS Console → S3 → Create bucket.
2. Enter a globally unique bucket name, e.g. `banking-batch-iceberg-<your-name>`.
3. Select your AWS Region, e.g. `us-east-1`.
4. Keep Block Public Access enabled. Enable versioning if you want better demo governance.
5. Create the bucket, then create these prefixes (manually, or let the upload scripts create them):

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

Full demo-size dataset:

```bash
python data_generator/generate_banking_data.py \
  --output-dir sample_data/generated \
  --batch-date 2026-04-25 \
  --customers 100000 --accounts 150000 --transactions 1000000
```

Quick test-size dataset:

```bash
python data_generator/generate_banking_data.py \
  --output-dir sample_data/generated \
  --batch-date 2026-04-25 \
  --customers 1000 --accounts 1500 --transactions 10000
```

Upload to S3:

```bash
aws s3 sync sample_data/generated/batch_date=2026-04-25/ \
  s3://<bucket-name>/banking/raw/batch_date=2026-04-25/
```

## Step 3: Create IAM Role For EMR Serverless

Create a role named `EMRServerlessBankingJobRole`, trusted entity:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "emr-serverless.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

Example inline policy (S3 + Glue + Athena + logs — broad for a learning project, narrow later if needed):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::<bucket-name>", "arn:aws:s3:::<bucket-name>/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["glue:*", "athena:*", "logs:*"],
      "Resource": "*"
    }
  ]
}
```

## Step 4: Create Glue Database

AWS Glue Console → Data Catalog → Databases → Add database → name it `banking_iceberg_db`. (The PySpark jobs also run `CREATE DATABASE IF NOT EXISTS`, so this is optional but makes setup easy to verify.)

## Step 5: Configure Athena

Athena Console → Settings → set query result location to `s3://<bucket-name>/banking/athena-results/` → Save. Select data source `AwsDataCatalog`, database `banking_iceberg_db`. Optionally run `sql/create_iceberg_tables.sql` (the pipeline can also create tables from Spark).

## Step 6: Create EMR Serverless Application

Created manually from the console — the Airflow DAG submits jobs to this existing application, avoiding giving the MWAA execution role broad `emr-serverless:CreateApplication` permission.

1. EMR Console → EMR Serverless → Create application.
2. Name: `banking-batch-iceberg-emr-serverless`. Type: Spark. Release label: `emr-7.13.0`.
3. Enable auto-start and auto-stop (e.g. 15 minute idle timeout).
4. Copy the application ID (looks like `00f1abcd2345xyz9`).

Spark submit parameters used throughout the project:

```text
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
--conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog
--conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
--conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
--conf spark.sql.catalog.glue_catalog.warehouse=s3://<bucket-name>/banking/curated/warehouse
--conf spark.sql.defaultCatalog=glue_catalog
```

## Step 7: Upload PySpark Jobs To S3

```bash
chmod +x scripts/upload_project_to_s3.sh
./scripts/upload_project_to_s3.sh <bucket-name>
```

Uploads to `s3://<bucket-name>/banking/scripts/pyspark_jobs/`.

## Step 8: Airflow / MWAA Setup

Required provider: `apache-airflow-providers-amazon`. Copy `airflow/dags/banking_batch_iceberg_dag.py` to the MWAA DAGs S3 folder.

Airflow Variables to create:

| Variable | Example |
|---|---|
| `BANKING_AWS_CONN_ID` | `aws_default` |
| `BANKING_AWS_REGION` | `us-east-1` |
| `BANKING_BUCKET` | `<bucket-name>` |
| `BANKING_GLUE_DB` | `banking_iceberg_db` |
| `BANKING_EMR_APPLICATION_ID` | `<emr-serverless-application-id>` |
| `BANKING_EMR_JOB_ROLE_ARN` | `arn:aws:iam::<account-id>:role/EMRServerlessBankingJobRole` |

Attach this policy to the MWAA execution role (auto-created by MWAA, named `AmazonMWAA-<environment-name>-<random-suffix>`), not the EMR job role:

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

In the Airflow UI: Admin → Variables → add each variable above → enable the DAG `banking_batch_iceberg_pipeline` → trigger it with a config matching your raw S3 batch folder:

```json
{ "batch_date": "2026-04-25" }
```

Using `batch_date` explicitly avoids timezone confusion — a run triggered at `2026-04-25 03:21` IST may still have a UTC logical date of `2026-04-24`, so relying on the logical date alone makes the S3 folder lookup unpredictable.

## Step 9: Manual EMR Serverless Job Test (optional)

Test one job before running the full DAG:

```bash
APPLICATION_ID=<application-id> \
JOB_ROLE_ARN=arn:aws:iam::<account-id>:role/EMRServerlessBankingJobRole \
BUCKET_NAME=<bucket-name> \
BATCH_DATE=2026-04-25 \
./scripts/submit_emr_job_examples.sh
```

Submits a customer validation job and a transaction Iceberg merge job example. In normal flow, Airflow submits all jobs in the correct order.

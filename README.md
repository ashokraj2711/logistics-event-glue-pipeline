# Logistics Event-Driven Data Processing Pipeline

An event-driven AWS data engineering pipeline that automates logistics shipment data processing using Amazon S3, Amazon EventBridge, AWS Lambda, AWS Glue, Amazon Athena, and Amazon SNS.

The pipeline processes shipment data from multiple distribution hubs, validates and transforms records, separates valid and rejected data, generates business analytics reports, and sends email notifications when failures occur.

## Architecture

### Main Data Processing Flow

```text
Amazon S3 (Raw Data)
        ↓
  Amazon EventBridge
        ↓
     AWS Lambda
        ↓
     AWS Glue
        ↓
    Amazon S3
   ├── Processed Data
   ├── Rejected Data
   └── Curated Reports
        ↓
    Amazon Athena
        ↓
 Business Analytics Reports
```

### Failure Notification Flow

```text
AWS Lambda Failure
        ↓
     Amazon SNS
        ↓
  Email Notification


AWS Glue Job Failure
        ↓
  Amazon EventBridge
        ↓
     Amazon SNS
        ↓
  Email Notification
```

## Project Workflow

### 1. Data Ingestion
- Shipment CSV files from multiple distribution hubs are uploaded to the Amazon S3 `raw/` folder.
- Amazon EventBridge detects S3 Object Created events.
- EventBridge forwards the event to an AWS Lambda function.

### 2. Pipeline Orchestration
- AWS Lambda receives the S3 event.
- Uses Boto3 to identify the uploaded object's details.
- Retrieves the object's last-modified timestamp to generate partition information.
- Dynamically constructs S3 source and destination paths.
- Triggers the AWS Glue ETL job using `start_job_run()`.

### 3. ETL Processing with AWS Glue

The Glue job uses Python, Pandas, and AWS Wrangler to perform the following operations:

**Extraction**
- Reads shipment CSV data directly from Amazon S3.

**Data Cleaning**
- Standardizes string values.
- Removes unnecessary leading and trailing whitespace.
- Converts date columns into datetime types.
- Converts numeric columns into appropriate numeric types.
- Handles missing and inconsistent values.

**Data Validation**
- Identifies missing mandatory fields.
- Validates shipment weights and shipping costs.
- Identifies duplicate shipment records.
- Separates valid and invalid records.
- Generates rejection reasons for invalid records.

**Data Transformation**
- Calculates delivery duration in days.
- Identifies delayed deliveries using a 3-day delivery threshold.

**Data Loading**
- Stores valid records in the S3 `processed/` folder.
- Stores invalid records and their rejection reasons in the S3 `rejected/` folder.
- Uses year, month, day, hour, and minute partitions.

### 4. Business Analytics with Amazon Athena

Amazon Athena executes SQL queries against the processed shipment data to generate business reports.

The pipeline generates the following analytical reports:

1. Total number of shipments.
2. Shipment distribution by status.
3. Hub with the highest number of shipments.
4. Average delivery duration.
5. Destinations with the highest shipment volume.
6. Delivery success percentage.
7. Hub with the highest average delivery duration.
8. Total shipping revenue by hub.
9. Destinations with the highest delayed-delivery rate.
10. Average shipping cost per kilogram for each hub.

The generated reports are stored in the S3 `curated/` folder.

### 5. Monitoring and Failure Notifications

Amazon SNS is used to deliver email notifications about pipeline failures.

**Lambda failure notifications**
- The Lambda function sends failure notifications directly to an SNS topic.

**Glue job failure notifications**
- Amazon EventBridge monitors AWS Glue job state-change events.
- The EventBridge rule captures the following job states:
  - FAILED
  - STOPPED
  - EXPIRED
  - TIMEOUT
- Matching events are forwarded to the same SNS topic.

**Email notifications**
- Amazon SNS sends email notifications whenever a configured failure event is received.
- This provides visibility into pipeline failures without manually checking AWS services.

## AWS Services and Technologies

| Service / Technology | Purpose |
|---|---|
| Amazon S3 | Raw, processed, rejected, and curated data storage |
| Amazon EventBridge | Event detection and event-driven orchestration |
| AWS Lambda | Triggers Glue jobs and sends failure notifications |
| AWS Glue | ETL processing |
| Amazon Athena | SQL-based business analytics |
| Amazon SNS | Email notifications |
| Amazon CloudWatch | Logs and monitoring |
| Python | ETL and orchestration logic |
| Pandas | Data cleaning and transformation |
| Boto3 | AWS service interaction |
| AWS Wrangler | S3 and Athena integration |
| SQL | Business analytics |

## S3 Data Organization

```text
S3 Bucket
│
├── raw/
│   └── Shipment CSV files
│
├── processed/
│   └── shipments/
│       └── year=YYYY/month=MM/day=DD/hour=HH/minute=MM/
│
├── rejected/
│   └── shipments/
│       └── year=YYYY/month=MM/day=DD/hour=HH/minute=MM/
│
├── curated/
│   └── shipments_reports/
│       └── Business analytics CSV reports
│
└── results/
    └── Athena query results
```

## Key Features

- Event-driven data ingestion.
- Automated Glue job execution using Lambda and Boto3.
- Data quality validation and rejection handling.
- Duplicate record detection.
- Dynamic time-based S3 partitioning.
- Automated business analytics using Athena.
- Failure event detection using EventBridge.
- Centralized SNS email notifications.
- CloudWatch-based monitoring and logging.

## Repository Structure

```text
logistics-event-glue-pipeline/
│
├── glue/
│   └── logistics_etl.py
│
├── lambda/
│   └── trigger_glue_job.py
│
├── sample_data/
│   └── shipment CSV files
│
├── analytics/
│   └── business_queries.sql
│
├── reports/
│
└── README.md
```

*Adjust the repository structure to match the actual files you publish.*

## Setup and Deployment

1. Create an Amazon S3 bucket and configure the required data folders.
2. Upload shipment CSV files to the `raw/` prefix.
3. Create the necessary IAM roles and permissions for Lambda and Glue.
4. Create and configure the AWS Glue ETL job.
5. Deploy the Lambda function responsible for triggering the Glue job.
6. Configure Amazon EventBridge to detect S3 Object Created events under the `raw/` prefix.
7. Configure SNS and subscribe your email address to the notification topic.
8. Configure Lambda failure notifications.
9. Create an EventBridge rule for Glue job failure state changes and connect it to SNS.
10. Configure CloudWatch logging and monitoring.
11. Run an end-to-end test by uploading a shipment CSV file.

## Business Rule

For delivery-delay analysis, this project assumes a delivery SLA of **3 calendar days after dispatch**.

A delivered shipment is considered delayed when its delivery duration exceeds 3 days.

This is an assumed business rule for this project, not an externally supplied logistics SLA.

## Security

- AWS credentials are not stored in the source code.
- IAM roles are used to grant AWS services the permissions required for their tasks.
- Sensitive configuration and account-specific information should not be committed to the repository.
- Sample datasets should contain synthetic or non-sensitive information.

## Project Objective

The objective of this project is to demonstrate how AWS services can work together to build an automated, event-driven data pipeline that handles data ingestion, ETL processing, data quality, business analytics, monitoring, and failure notifications.

**Technologies:** Python | Pandas | SQL | AWS S3 | AWS Glue | AWS Lambda | Amazon EventBridge | Amazon Athena | Amazon SNS | Amazon CloudWatch | Boto3 | AWS Wrangler

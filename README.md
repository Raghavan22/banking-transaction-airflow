# Banking Transaction Airflow Pipeline

## Project Overview

This project implements an end-to-end banking transaction processing pipeline using Apache Airflow, PostgreSQL, Docker, and Python.

The pipeline reads transaction data from a CSV file, validates the records, separates valid and rejected transactions, loads the results into PostgreSQL, and generates a data quality summary.

## Architecture

```text
CSV Transaction File
        |
        v
File Sensor
        |
        v
Transaction Validation
        |
        v
Choose Processing Path
       / \
      /   \
     v     v
Valid     Rejected
Transactions Transactions
     |         |
     v         v
PostgreSQL   PostgreSQL
     \         /
      \       /
       v     v
Data Quality Summary
        |
        v
       End

Technologies Used
Apache Airflow 2.10.5
PostgreSQL 16
Docker
Docker Compose
Python
CSV
SQL

Project Structure
banking-transaction-airflow/
│
├── dags/
│   └── banking_transaction_dag.py
│
├── data/
│   └── transactions_2026_08_23.csv
│
├── scripts/
│   └── init_db.sql
│
├── config/
├── plugins/
├── logs/
│
├── docker-compose.yml
├── requirements.txt
├── .env
├── .gitignore
└── README.md


Pipeline Workflow
Wait for the transaction CSV file.
Read transaction records.
Validate account IDs against PostgreSQL.
Validate transaction types.
Validate transaction amounts.
Validate timestamps.
Detect duplicate transaction IDs.
Separate valid and rejected transactions.
Load valid transactions into PostgreSQL.
Load rejected transactions into PostgreSQL.
Generate a data quality summary.
Complete the pipeline.

Database Tables
accounts

Stores valid banking accounts.

transactions
Stores valid transactions.
transaction_id
account_id
type
amount
transaction_timestamp
loaded_at


rejected_transactions
Stores invalid transactions and rejection reasons.
id
transaction_id
account_id
type
amount
transaction_timestamp
reason
rejected_at


data_quality_summary
Stores data quality metrics.
id
processing_date
total_records
valid_records
invalid_records
duplicate_records
processed_at


Validation Rules

Transactions are rejected when they contain:

Missing transaction ID
Duplicate transaction ID
Invalid account ID
Invalid transaction type
Negative amount
Invalid amount
Malformed timestamp


Idempotency

Valid transactions use:
ON CONFLICT (transaction_id) DO NOTHING

This prevents duplicate valid transactions when the DAG is rerun.

Rejected transactions are also checked before insertion to avoid inserting the same rejected record repeatedly.


Example Results
Valid Data Test
Total records: 5
Valid records: 5
Invalid records: 0
Duplicate records: 0


Invalid Data Test
Total records: 6
Valid records: 1
Invalid records: 5
Duplicate records: 1


Running the Project
Start the containers:
docker compose up -d

Check container status:
docker compose ps

Open Airflow:
http://localhost:8081

Trigger the DAG:
banking_transaction_processing



Database Verification
Connect to PostgreSQL:
docker exec -it banking-transaction-postgres psql -U banking -d banking

Check valid transactions:
SELECT * FROM transactions;

Check rejected transactions:
SELECT * FROM rejected_transactions;

Check data quality summary:
SELECT * FROM data_quality_summary;


Key Features
Automated file detection
PostgreSQL account validation
Data quality validation
Duplicate detection
Branching using Airflow
Valid transaction processing
Rejected transaction processing
PostgreSQL data loading
Idempotent transaction loading
Data quality summary generation
Docker-based deployment
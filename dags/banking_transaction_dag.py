from datetime import datetime, timedelta
import csv
import json

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule


DATA_FILE = "/opt/airflow/data/transactions_2026_08_23.csv"
VALID_FILE = "/opt/airflow/data/valid_transactions.json"
REJECTED_FILE = "/opt/airflow/data/rejected_transactions.json"


default_args = {
    "owner": "Raghavan",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def validate_transactions():
    """Validate banking transactions from the CSV file."""

    valid_transactions = []
    rejected_transactions = []
    seen_transaction_ids = set()

    valid_types = {"CREDIT", "DEBIT"}

    postgres_hook = PostgresHook(
        postgres_conn_id="banking_postgres"
    )

    records = postgres_hook.get_records(
        "SELECT account_id FROM accounts WHERE status = 'ACTIVE'"
    )

    valid_accounts = {record[0] for record in records}

    print(f"Valid accounts: {valid_accounts}")

    with open(DATA_FILE, "r", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:

            transaction_id = row.get(
                "transaction_id", ""
            ).strip()

            account_id = row.get(
                "account_id", ""
            ).strip()

            transaction_type = row.get(
                "type", ""
            ).strip()

            amount = row.get(
                "amount", ""
            ).strip()

            timestamp = row.get(
                "timestamp", ""
            ).strip()

            rejection_reason = None

            # Missing transaction ID
            if not transaction_id:
                rejection_reason = "Missing transaction ID"

            # Duplicate transaction ID
            elif transaction_id in seen_transaction_ids:
                rejection_reason = "Duplicate transaction ID"

            # Invalid account
            elif account_id not in valid_accounts:
                rejection_reason = "Invalid account"

            # Invalid transaction type
            elif transaction_type not in valid_types:
                rejection_reason = "Invalid transaction type"

            # Negative or invalid amount
            else:
                try:
                    amount_value = float(amount)

                    if amount_value < 0:
                        rejection_reason = "Negative amount"

                except ValueError:
                    rejection_reason = "Invalid amount"

            # Malformed timestamp
            if rejection_reason is None:
                try:
                    datetime.fromisoformat(
                        timestamp.replace("Z", "+00:00")
                    )
                except ValueError:
                    rejection_reason = "Malformed timestamp"

            if rejection_reason:

                row["rejection_reason"] = rejection_reason

                rejected_transactions.append(row)

            else:

                valid_transactions.append(row)

                seen_transaction_ids.add(transaction_id)

    with open(VALID_FILE, "w") as file:
        json.dump(valid_transactions, file)

    with open(REJECTED_FILE, "w") as file:
        json.dump(rejected_transactions, file)

    print(f"Valid transactions: {len(valid_transactions)}")

    print(
        f"Rejected transactions: "
        f"{len(rejected_transactions)}"
    )

    return {
        "valid_count": len(valid_transactions),
        "rejected_count": len(rejected_transactions),
    }


def choose_processing_path():
    """Choose valid and/or rejected processing paths."""

    with open(VALID_FILE, "r") as file:
        valid_transactions = json.load(file)

    with open(REJECTED_FILE, "r") as file:
        rejected_transactions = json.load(file)

    tasks_to_run = []

    if valid_transactions:
        tasks_to_run.append(
            "process_valid_transactions"
        )

    if rejected_transactions:
        tasks_to_run.append(
            "process_rejected_transactions"
        )

    if not tasks_to_run:
        return "end"

    return tasks_to_run


def load_valid_transactions():
    """Load valid transactions into PostgreSQL."""

    with open(VALID_FILE, "r") as file:
        valid_transactions = json.load(file)

    if not valid_transactions:
        print("No valid transactions to load.")
        return

    postgres_hook = PostgresHook(
        postgres_conn_id="banking_postgres"
    )

    insert_sql = """
        INSERT INTO transactions (
            transaction_id,
            account_id,
            type,
            amount,
            transaction_timestamp
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (transaction_id) DO NOTHING
    """

    for transaction in valid_transactions:

        timestamp = transaction["timestamp"].replace(
            "Z",
            "+00:00"
        )

        transaction_timestamp = datetime.fromisoformat(
            timestamp
        ).replace(tzinfo=None)

        postgres_hook.run(
            insert_sql,
            parameters=(
                transaction["transaction_id"],
                transaction["account_id"],
                transaction["type"],
                float(transaction["amount"]),
                transaction_timestamp,
            ),
        )

    print(
        f"Processed valid transactions: "
        f"{len(valid_transactions)}"
    )


def load_rejected_transactions():
    """Load invalid transactions into PostgreSQL safely."""

    with open(REJECTED_FILE, "r") as file:
        rejected_transactions = json.load(file)

    if not rejected_transactions:
        print("No rejected transactions to load.")
        return

    postgres_hook = PostgresHook(
        postgres_conn_id="banking_postgres"
    )

    insert_sql = """
        INSERT INTO rejected_transactions (
            transaction_id,
            account_id,
            type,
            amount,
            transaction_timestamp,
            reason
        )
        SELECT %s, %s, %s, %s, %s, %s
        WHERE NOT EXISTS (
            SELECT 1
            FROM rejected_transactions
            WHERE transaction_id IS NOT DISTINCT FROM %s
              AND account_id IS NOT DISTINCT FROM %s
              AND type IS NOT DISTINCT FROM %s
              AND reason = %s
        )
    """

    inserted_count = 0

    for transaction in rejected_transactions:

        amount = transaction.get("amount")

        try:
            amount = float(amount)
        except (ValueError, TypeError):
            amount = None

        transaction_id = transaction.get("transaction_id") or None
        account_id = transaction.get("account_id") or None
        transaction_type = transaction.get("type") or None
        timestamp = transaction.get("timestamp") or None
        reason = transaction.get("rejection_reason")

        postgres_hook.run(
            insert_sql,
            parameters=(
                transaction_id,
                account_id,
                transaction_type,
                amount,
                timestamp,
                reason,
                transaction_id,
                account_id,
                transaction_type,
                reason,
            ),
        )

        inserted_count += 1

    print(
        f"Processed rejected transactions: "
        f"{len(rejected_transactions)}"
    )

def generate_data_quality_summary():
    """Generate and store the data quality summary."""

    with open(VALID_FILE, "r") as file:
        valid_transactions = json.load(file)

    with open(REJECTED_FILE, "r") as file:
        rejected_transactions = json.load(file)

    total_records = (
        len(valid_transactions)
        + len(rejected_transactions)
    )

    duplicate_records = sum(
        1
        for transaction in rejected_transactions
        if transaction.get("rejection_reason")
        == "Duplicate transaction ID"
    )

    processing_date = datetime.now().date()

    postgres_hook = PostgresHook(
        postgres_conn_id="banking_postgres"
    )

    # Remove the previous summary for the same processing date
    postgres_hook.run(
        """
        DELETE FROM data_quality_summary
        WHERE processing_date = %s
        """,
        parameters=(processing_date,),
    )

    # Insert the latest summary
    summary_sql = """
        INSERT INTO data_quality_summary (
            processing_date,
            total_records,
            valid_records,
            invalid_records,
            duplicate_records
        )
        VALUES (%s, %s, %s, %s, %s)
    """

    postgres_hook.run(
        summary_sql,
        parameters=(
            processing_date,
            total_records,
            len(valid_transactions),
            len(rejected_transactions),
            duplicate_records,
        ),
    )

    print("Data quality summary created:")
    print(f"Total records: {total_records}")
    print(f"Valid records: {len(valid_transactions)}")
    print(
        f"Invalid records: "
        f"{len(rejected_transactions)}"
    )
    print(
        f"Duplicate records: "
        f"{duplicate_records}"
    )


with DAG(
    dag_id="banking_transaction_processing",
    default_args=default_args,
    description="Banking transaction processing pipeline",
    start_date=datetime(2026, 8, 25),
    schedule=None,
    catchup=False,
    tags=["banking", "transactions"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    wait_for_file = FileSensor(
        task_id="wait_for_transaction_file",
        filepath="transactions_2026_08_23.csv",
        fs_conn_id="postgres_banking",
        poke_interval=30,
        timeout=300,
        mode="poke",
    )

    validate = PythonOperator(
        task_id="validate_transactions",
        python_callable=validate_transactions,
    )

    branch = BranchPythonOperator(
        task_id="choose_processing_path",
        python_callable=choose_processing_path,
    )

    process_valid = PythonOperator(
        task_id="process_valid_transactions",
        python_callable=load_valid_transactions,
    )

    process_rejected = PythonOperator(
        task_id="process_rejected_transactions",
        python_callable=load_rejected_transactions,
    )

    generate_summary = PythonOperator(
        task_id="generate_data_quality_summary",
        python_callable=generate_data_quality_summary,
        trigger_rule=(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
        ),
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=(
            TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
        ),
    )

    start >> wait_for_file >> validate >> branch

    branch >> process_valid >> generate_summary
    branch >> process_rejected >> generate_summary

    generate_summary >> end
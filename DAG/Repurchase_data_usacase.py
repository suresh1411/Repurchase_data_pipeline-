from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ID = "suresh-dataengineering"
BUCKET_NAME = "source_landing_zone"

SOURCE_FILE = "Repurchase_Product.csv"

# If the file is inside input folder, use:
# SOURCE_FILE = "input/Repurchase_Product.csv"

LOCATION = "US"

BRONZE_TABLE = (
    "suresh-dataengineering.Bronze_layer.Repurchase_raw_data"
)

SILVER_TABLE = (
    "suresh-dataengineering.Silver_layer.Repurchase_stage_data"
)

GOLDEN_TABLE = (
    "suresh-dataengineering.Golden_layer.Repurchased_curated_data"
)


# Audit table names

BRONZE_AUDIT = (
    "suresh-dataengineering.Bronze_layer.Repurchase_Bronze_Audit"
)

SILVER_AUDIT = (
    "suresh-dataengineering.Silver_layer.Repurchase_Silver_Audit"
)

GOLDEN_AUDIT = (
    "suresh-dataengineering.Golden_layer.Repurchase_Golden_Audit"
)

USECASE_NAME = "Repurchase Data Pipeline"


# ==================================================
# 2. FOLDER CONFIGURATION
# ==================================================

# Current project structure:
#
# Repurchase_data_usecase/
#
#   AUDIT/
#       Repurchase_Bronze_Audit.sql
#       Repurchase_Silver_Audit.sql
#       Repurchase_Golden_Audit.sql
#
#   DAG/
#       Repurchase_data_usacase.py
#
#   SQL/
#       Bronze.sql
#       Silver.sql
#       Golden_Create.sql
#       Golden_Expire.sql
#       Golden_Insert.sql
#
#   DOCS/
#   cloudbuild.yaml
#   README.md

DAG_DIR = Path(__file__).resolve().parent

SQL_DIR = DAG_DIR / "SQL"
AUDIT_DIR = DAG_DIR / "AUDIT"


# ==================================================
# 3. DEFAULT ARGUMENTS
# ==================================================

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime(2026, 12, 10),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# ==================================================
# 4. COMMON FUNCTIONS
# ==================================================

def read_sql(filename):
    """Read transformation SQL files."""

    sql_file = SQL_DIR / filename

    if not sql_file.exists():
        raise FileNotFoundError(
            f"SQL file not found: {sql_file}"
        )

    return sql_file.read_text(encoding="utf-8")


def read_audit_sql(filename):
    """Read audit SQL files."""

    sql_file = AUDIT_DIR / filename

    if not sql_file.exists():
        raise FileNotFoundError(
            f"Audit SQL file not found: {sql_file}"
        )

    return sql_file.read_text(encoding="utf-8")


def get_client():
    """Create BigQuery client."""

    hook = BigQueryHook(
        gcp_conn_id="google_cloud_default",
        use_legacy_sql=False,
        location=LOCATION,
    )

    return hook.get_client(
        project_id=PROJECT_ID
    )


def get_count(client, table, condition=None):
    """Get record count from BigQuery table."""

    query = f"""
        SELECT COUNT(*) AS record_count
        FROM `{table}`
    """

    if condition:
        query += f" WHERE {condition}"

    query_job = client.query(
        query,
        location=LOCATION,
    )

    row = next(iter(query_job.result()))

    return int(row["record_count"])


def get_task_run_details(context, task_id):
    """Get task instance from current DAG run."""

    dag_run = context["dag_run"]

    task_instance = dag_run.get_task_instance(
        task_id=task_id,
        map_index=-1,
    )

    if task_instance is None:
        raise ValueError(
            f"Task instance not found: {task_id}"
        )

    return task_instance


def get_task_job_id(context, task_id):
    """Get BigQuery job ID from XCom."""

    ti = context["ti"]

    job_id = ti.xcom_pull(
        task_ids=task_id,
        key="return_value",
    )

    if isinstance(job_id, dict):
        job_id = job_id.get("job_id")

    if not isinstance(job_id, str) or not job_id.strip():
        raise ValueError(
            f"BigQuery job ID not found in XCom for {task_id}. "
            "Check the operator logs and provider version."
        )

    return job_id


def get_dml_affected_rows(client, context, task_id):
    """Get affected rows from BigQuery DML job."""

    job_id = get_task_job_id(
        context,
        task_id,
    )

    job = client.get_job(
        job_id,
        project=PROJECT_ID,
        location=LOCATION,
    )

    job.result()

    affected_rows = job.num_dml_affected_rows

    if affected_rows is None:
        raise ValueError(
            "BigQuery did not return DML affected-row statistics "
            f"for job {job_id}"
        )

    return int(affected_rows)


def insert_audit(client, table, columns, values):
    """Insert audit record using BigQuery parameters."""

    from google.cloud import bigquery

    placeholders = ", ".join(
        f"@p{i}" for i in range(len(values))
    )

    column_sql = ", ".join(columns)

    query = f"""
        INSERT INTO `{table}` ({column_sql})
        VALUES ({placeholders})
    """

    parameters = []

    for i, value in enumerate(values):

        if isinstance(value, datetime):

            parameters.append(
                bigquery.ScalarQueryParameter(
                    f"p{i}",
                    "TIMESTAMP",
                    value,
                )
            )

        elif isinstance(value, bool):

            parameters.append(
                bigquery.ScalarQueryParameter(
                    f"p{i}",
                    "BOOL",
                    value,
                )
            )

        elif isinstance(value, int):

            parameters.append(
                bigquery.ScalarQueryParameter(
                    f"p{i}",
                    "INT64",
                    value,
                )
            )

        elif isinstance(value, float):

            parameters.append(
                bigquery.ScalarQueryParameter(
                    f"p{i}",
                    "FLOAT64",
                    value,
                )
            )

        else:

            parameters.append(
                bigquery.ScalarQueryParameter(
                    f"p{i}",
                    "STRING",
                    value,
                )
            )

    job_config = bigquery.QueryJobConfig(
        query_parameters=parameters
    )

    client.query(
        query,
        job_config=job_config,
        location=LOCATION,
    ).result()


def utc_now():
    """Return current UTC timestamp."""

    return datetime.now(timezone.utc)


# ==================================================
# 5. BRONZE AUDIT
# ==================================================

def record_bronze_audit(**context):

    client = get_client()

    load_task = get_task_run_details(
        context,
        "load_csv_directly_to_bronze",
    )

    if load_task.state != "success":
        raise ValueError(
            f"Bronze load did not succeed: {load_task.state}"
        )

    # Bronze uses WRITE_TRUNCATE.
    # Therefore, the current table count represents
    # the current source file records.

    bronze_count = get_count(
        client,
        BRONZE_TABLE,
    )

    start_time = load_task.start_date or utc_now()

    end_time = load_task.end_date or utc_now()

    insert_audit(
        client,
        BRONZE_AUDIT,
        [
            "USECASE_NAME",
            "RUN_ID",
            "SOURCE_FILE",
            "RECORDS_LOADED_THIS_RUN",
            "TOTAL_RECORDS_IN_BRONZE",
            "LOAD_STATUS",
            "START_TIME",
            "END_TIME",
            "ERROR_MESSAGE",
        ],
        [
            USECASE_NAME,
            context["run_id"],
            f"gs://{BUCKET_NAME}/{SOURCE_FILE}",
            bronze_count,
            bronze_count,
            "SUCCESS",
            start_time,
            end_time,
            None,
        ],
    )

    print(f"Bronze count: {bronze_count}")

    print("Bronze audit inserted successfully.")


# ==================================================
# 6. SILVER AUDIT
# ==================================================

def record_silver_audit(**context):

    client = get_client()

    silver_task = get_task_run_details(
        context,
        "load_silver",
    )

    if silver_task.state != "success":
        raise ValueError(
            f"Silver load did not succeed: {silver_task.state}"
        )

    bronze_count = get_count(
        client,
        BRONZE_TABLE,
    )

    silver_count = get_count(
        client,
        SILVER_TABLE,
    )

    # Calculate exact duplicate records.

    duplicate_query = f"""
        SELECT
            COUNT(*) -
            COUNT(DISTINCT TO_JSON_STRING(STRUCT(
                CID,
                UPC,
                OID,
                DT,
                R_DT,
                PRC,
                QTY,
                AMT,
                R_QTY,
                R_AMT,
                WEB_PROD_ID,
                GMM_DESC,
                PARENT_MDSE_DIVN_DESC
            ))) AS duplicate_count

        FROM `{BRONZE_TABLE}`
    """

    duplicate_row = next(
        iter(
            client.query(
                duplicate_query,
                location=LOCATION,
            ).result()
        )
    )

    duplicate_count = int(
        duplicate_row["duplicate_count"]
    )

    # Calculate rejected records.

    rejected_count = get_count(
        client,
        BRONZE_TABLE,
        "SAFE_CAST(CID AS INT64) IS NULL",
    )

    start_time = silver_task.start_date or utc_now()

    end_time = silver_task.end_date or utc_now()

    insert_audit(
        client,
        SILVER_AUDIT,
        [
            "USECASE_NAME",
            "RUN_ID",
            "SOURCE_TABLE",
            "TARGET_TABLE",
            "BRONZE_COUNT",
            "DUPLICATE_COUNT",
            "SILVER_COUNT",
            "REJECTED_COUNT",
            "LOAD_STATUS",
            "START_TIME",
            "END_TIME",
            "ERROR_MESSAGE",
        ],
        [
            USECASE_NAME,
            context["run_id"],
            BRONZE_TABLE,
            SILVER_TABLE,
            bronze_count,
            duplicate_count,
            silver_count,
            rejected_count,
            "SUCCESS",
            start_time,
            end_time,
            None,
        ],
    )

    print(f"Bronze count: {bronze_count}")

    print(f"Duplicate count: {duplicate_count}")

    print(f"Rejected CID count: {rejected_count}")

    print(f"Silver count: {silver_count}")

    print("Silver audit inserted successfully.")


# ==================================================
# 7. GOLDEN AUDIT
# ==================================================

def record_golden_audit(**context):

    client = get_client()

    expire_task = get_task_run_details(
        context,
        "expire_golden_records",
    )

    insert_task = get_task_run_details(
        context,
        "insert_golden_records",
    )

    if expire_task.state != "success":
        raise ValueError(
            f"Golden expire task failed: {expire_task.state}"
        )

    if insert_task.state != "success":
        raise ValueError(
            f"Golden insert task failed: {insert_task.state}"
        )

    # Get actual affected rows from BigQuery DML jobs.

    expired_count = get_dml_affected_rows(
        client,
        context,
        "expire_golden_records",
    )

    inserted_count = get_dml_affected_rows(
        client,
        context,
        "insert_golden_records",
    )

    silver_count = get_count(
        client,
        SILVER_TABLE,
    )

    active_count = get_count(
        client,
        GOLDEN_TABLE,
        "IS_ACTIVE = TRUE",
    )

    start_time = expire_task.start_date or utc_now()

    end_time = insert_task.end_date or utc_now()

    insert_audit(
        client,
        GOLDEN_AUDIT,
        [
            "USECASE_NAME",
            "RUN_ID",
            "SOURCE_TABLE",
            "TARGET_TABLE",
            "SILVER_COUNT",
            "GOLDEN_INSERT_COUNT",
            "GOLDEN_EXPIRE_COUNT",
            "GOLDEN_ACTIVE_COUNT",
            "LOAD_STATUS",
            "START_TIME",
            "END_TIME",
            "ERROR_MESSAGE",
        ],
        [
            USECASE_NAME,
            context["run_id"],
            SILVER_TABLE,
            GOLDEN_TABLE,
            silver_count,
            inserted_count,
            expired_count,
            active_count,
            "SUCCESS",
            start_time,
            end_time,
            None,
        ],
    )

    print(f"Silver count: {silver_count}")

    print(f"Golden inserted count: {inserted_count}")

    print(f"Golden expired count: {expired_count}")

    print(f"Golden active count: {active_count}")

    print("Golden audit inserted successfully.")


# ==================================================
# 8. DAG DEFINITION
# ==================================================
with DAG(
    dag_id="repurchase_data_pipeline",

    description="Repurchase CSV to BigQuery Bronze, Silver and Golden",

    default_args=default_args,

    schedule="*/10 * * * *",

    catchup=False,

    max_active_runs=1,

    tags=["repurchase", "gcp", "bigquery", "audit"],

) as dag:

    # ==================================================
    # 9. CREATE AUDIT TABLES
    # ==================================================

    create_bronze_audit_table = BigQueryInsertJobOperator(

        task_id="create_bronze_audit_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_audit_sql(
                    "Repurchase_Bronze_Audit.sql"
                ),
                "useLegacySql": False,
            }
        },
    )


    create_silver_audit_table = BigQueryInsertJobOperator(

        task_id="create_silver_audit_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_audit_sql(
                    "Repurchase_Silver_Audit.sql"
                ),
                "useLegacySql": False,
            }
        },
    )


    create_golden_audit_table = BigQueryInsertJobOperator(

        task_id="create_golden_audit_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_audit_sql(
                    "Repurchase_Golden_Audit.sql"
                ),
                "useLegacySql": False,
            }
        },
    )

    # ==================================================
    # 9.1 CI/CD DEPLOYMENT TEST TABLE
    # ==================================================

    create_cicd_test_table = BigQueryInsertJobOperator(

        task_id="create_repurchase_cicd_test_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": """
                    CREATE TABLE IF NOT EXISTS
                    `suresh-dataengineering.Bronze_layer.Repurchase_CICD_Test`
                    (
                        EMP_NAME STRING,
                        EMP_ID INT64,
                        EMP_DESIGINATION STRING
                    );
                """,
                "useLegacySql": False,
            }
        },
    )


    # ==================================================
    # 10. BRONZE LAYER
    # ==================================================

    create_bronze = BigQueryInsertJobOperator(

        task_id="create_bronze_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_sql("Bronze.sql"),
                "useLegacySql": False,
            }
        },
    )


    load_bronze = GCSToBigQueryOperator(

        task_id="load_csv_directly_to_bronze",

        project_id=PROJECT_ID,

        bucket=BUCKET_NAME,

        source_objects=[
            SOURCE_FILE
        ],

        destination_project_dataset_table=BRONZE_TABLE,

        source_format="CSV",

        skip_leading_rows=1,

        autodetect=False,

        schema_fields=[
            {"name": "CID", "type": "STRING"},
            {"name": "UPC", "type": "STRING"},
            {"name": "OID", "type": "STRING"},
            {"name": "DT", "type": "STRING"},
            {"name": "R_DT", "type": "STRING"},
            {"name": "PRC", "type": "STRING"},
            {"name": "QTY", "type": "STRING"},
            {"name": "AMT", "type": "STRING"},
            {"name": "R_QTY", "type": "STRING"},
            {"name": "R_AMT", "type": "STRING"},
            {"name": "WEB_PROD_ID", "type": "STRING"},
            {"name": "GMM_DESC", "type": "STRING"},
            {
                "name": "PARENT_MDSE_DIVN_DESC",
                "type": "STRING",
            },
        ],

        create_disposition="CREATE_NEVER",

        write_disposition="WRITE_TRUNCATE",

        location=LOCATION,
    )


    bronze_audit = PythonOperator(

        task_id="record_repurchase_bronze_audit",

        python_callable=record_bronze_audit,
    )


    # ==================================================
    # 11. SILVER LAYER
    # ==================================================

    load_silver = BigQueryInsertJobOperator(

        task_id="load_silver",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_sql("Silver.sql"),
                "useLegacySql": False,
            }
        },
    )


    silver_audit = PythonOperator(

        task_id="record_repurchase_silver_audit",

        python_callable=record_silver_audit,
    )


    # ==================================================
    # 12. GOLDEN LAYER - SCD TYPE 2
    # ==================================================

    create_golden = BigQueryInsertJobOperator(

        task_id="create_golden_table",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_sql("Golden_Create.sql"),
                "useLegacySql": False,
            }
        },
    )


    expire_golden = BigQueryInsertJobOperator(

        task_id="expire_golden_records",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_sql("Golden_Expire.sql"),
                "useLegacySql": False,
            }
        },
    )


    insert_golden = BigQueryInsertJobOperator(

        task_id="insert_golden_records",

        project_id=PROJECT_ID,

        location=LOCATION,

        configuration={
            "query": {
                "query": read_sql("Golden_Insert.sql"),
                "useLegacySql": False,
            }
        },
    )


    golden_audit = PythonOperator(

        task_id="record_repurchase_golden_audit",

        python_callable=record_golden_audit,
    )


    # ==================================================
    # 13. TASK DEPENDENCIES
    # ==================================================

    # First create all three audit tables.

    [
        create_bronze_audit_table,
        create_silver_audit_table,
        create_golden_audit_table,
        create_cicd_test_table,
    ] >> create_bronze


    # Bronze processing.

    create_bronze >> load_bronze >> bronze_audit


    # Silver processing.

    bronze_audit >> load_silver >> silver_audit


    # Golden processing.

    silver_audit >> create_golden

    create_golden >> expire_golden

    expire_golden >> insert_golden

    insert_golden >> golden_audit
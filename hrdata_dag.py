"""
airflow/hrdata_dag.py
=====================
Cloud Composer (Airflow) DAG for the full HRDATA pipeline.
Replaces: Autosys job chain with dependency on metadata job.

DAG Flow:
  1. [Sensor] Wait for metadata job to complete (dependency, like Autosys)
  2. Determine delta cutoff timestamp (last successful run)
  3. Launch Pipeline 2 (parse + delta) on Dataflow
  4. Wait for Pipeline 2 to complete
  5. Launch Pipeline 3 (SCD2) on Dataflow
  6. Wait for Pipeline 3 to complete
  7. Run BigQuery MERGE to finalize SCD2 UPDATE closures
  8. Run data quality checks
  9. Update run metadata (mark pipeline as COMPLETED)
  10. Send success/failure notifications

Note: Pipeline 1 (Pub/Sub → hr_raw) runs continuously as a streaming job,
      not managed by this DAG. The DAG only orchestrates batch pipelines 2 & 3.

Deploy:
  gsutil cp airflow/hrdata_dag.py gs://hrdata-pipeline-bucket/dags/
  (Cloud Composer auto-syncs from GCS dags/ folder)
"""

from airflow import DAG
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTableExistenceSensor
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
from datetime import datetime, timedelta, timezone
import logging

logger = logging.getLogger(__name__)

# ---- CONFIGURATION ----
PROJECT_ID    = "hrdata-gcp-project"
REGION        = "us-central1"
DATASET_ID    = "hrdata"
GCS_BUCKET    = "gs://hrdata-pipeline-bucket"
DATAFLOW_SA   = f"hrdata-sa@{PROJECT_ID}.iam.gserviceaccount.com"
TEMP_LOCATION = f"{GCS_BUCKET}/dataflow-temp"
# -----------------------

default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            ["data-alerts@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=10),
    "execution_timeout": timedelta(hours=4),
}

dag = DAG(
    dag_id="hrdata_pipeline",
    description="HRDATA daily pipeline: Pub/Sub → hr_raw → hr_staging → hr_master (SCD2)",
    default_args=default_args,
    schedule_interval="0 2 * * *",   # 2:00 AM daily (after overnight Pub/Sub accumulation)
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,               # Only one run at a time (like Autosys serialization)
    tags=["hrdata", "scd2", "dataflow"],
)


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def get_delta_cutoff_ts(**context) -> str:
    """
    Determines the delta cutoff timestamp for Pipeline 2.
    Equivalent to: "after a particular date" in your last_modified_date filter.

    Logic:
      - First ever run: use yesterday midnight
      - Subsequent runs: use the last successful pipeline run timestamp from hr_metadata
    """
    bq_hook = BigQueryHook(project_id=PROJECT_ID, use_legacy_sql=False)

    query = f"""
        SELECT MAX(event_timestamp) as last_run_ts
        FROM `{PROJECT_ID}.{DATASET_ID}.hr_metadata`
        WHERE pipeline_name = 'PIPELINE_2_PARSE_DELTA'
          AND status = 'COMPLETED'
    """

    try:
        result = bq_hook.get_first(sql=query)
        last_run_ts = result[0] if result and result[0] else None
    except Exception:
        last_run_ts = None

    if last_run_ts is None:
        # First run — process all records from yesterday
        cutoff = (datetime.now(timezone.utc) - timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0
        ).isoformat()
        logger.info(f"First run detected — using cutoff: {cutoff}")
    else:
        # Use last successful run timestamp
        cutoff = str(last_run_ts)
        logger.info(f"Incremental run — using cutoff: {cutoff}")

    # Store in XCom for downstream tasks
    context["ti"].xcom_push(key="delta_cutoff_ts", value=cutoff)
    return cutoff


def check_metadata_dependency(**context) -> str:
    """
    Checks if the upstream metadata job has published a READY signal.
    Replaces: Autosys job dependency (your pipeline's dependency on the metadata job).

    Returns branch: 'proceed' or 'abort_no_metadata'
    """
    bq_hook = BigQueryHook(project_id=PROJECT_ID, use_legacy_sql=False)

    # Check for today's metadata signal from the upstream dependency
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    query = f"""
        SELECT COUNT(*) as cnt
        FROM `{PROJECT_ID}.{DATASET_ID}.hr_metadata`
        WHERE pipeline_name = 'UPSTREAM_DATA_READY'
          AND status = 'COMPLETED'
          AND DATE(event_timestamp) = '{today}'
    """

    try:
        result = bq_hook.get_first(sql=query)
        count  = result[0] if result else 0
    except Exception as e:
        logger.error(f"Metadata check failed: {e}")
        count = 0

    if count > 0:
        logger.info(f"✓ Metadata dependency satisfied for {today}")
        return "get_delta_cutoff"
    else:
        logger.warning(f"✗ Metadata not ready for {today} — aborting")
        return "abort_no_metadata"


def write_pipeline_metadata(pipeline_name: str, status: str, **context):
    """Writes pipeline run status to hr_metadata table (BigQuery)."""
    run_id     = context["run_id"]
    cutoff_ts  = context["ti"].xcom_pull(key="delta_cutoff_ts") or ""

    bq_hook = BigQueryHook(project_id=PROJECT_ID, use_legacy_sql=False)
    bq_hook.run_query(
        sql=f"""
            INSERT INTO `{PROJECT_ID}.{DATASET_ID}.hr_metadata`
            (run_id, pipeline_name, status, delta_cutoff_ts, event_timestamp)
            VALUES
            ('{run_id}', '{pipeline_name}', '{status}',
             TIMESTAMP('{cutoff_ts}'), CURRENT_TIMESTAMP())
        """,
        use_legacy_sql=False,
    )
    logger.info(f"Metadata written: {pipeline_name} → {status}")


def run_data_quality_checks(**context):
    """
    Runs post-SCD2 data quality checks against hr_master.
    Equivalent to QA step after your IICS pipeline completes.
    """
    bq_hook = BigQueryHook(project_id=PROJECT_ID, use_legacy_sql=False)

    checks = {
        "no_duplicate_current_records": f"""
            SELECT COUNT(*) FROM (
                SELECT emplid, COUNT(*) as cnt
                FROM `{PROJECT_ID}.{DATASET_ID}.hr_master`
                WHERE is_current = TRUE
                GROUP BY emplid HAVING cnt > 1
            )
        """,
        "no_null_scd_start": f"""
            SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET_ID}.hr_master`
            WHERE scd_effective_start IS NULL
        """,
        "no_hash_missing": f"""
            SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET_ID}.hr_master`
            WHERE record_hash IS NULL OR record_hash = ''
        """,
    }

    failures = []
    for check_name, query in checks.items():
        result = bq_hook.get_first(sql=query)
        count  = result[0] if result else -1
        if count > 0:
            failures.append(f"{check_name}: {count} violations")
            logger.error(f"DQ FAIL — {check_name}: {count} violations")
        else:
            logger.info(f"DQ PASS — {check_name}")

    if failures:
        raise ValueError(f"Data quality checks failed: {'; '.join(failures)}")

    logger.info("All data quality checks passed ✓")


# =============================================================================
# DAG TASKS
# =============================================================================

with dag:

    # ── TASK 0: Check metadata dependency (replaces Autosys job dependency) ──
    check_metadata = BranchPythonOperator(
        task_id="check_metadata_dependency",
        python_callable=check_metadata_dependency,
        doc_md="""
        Polls BigQuery hr_metadata to check if the upstream dependency job
        has published a COMPLETED signal for today. This replaces the Autosys
        job dependency on the metadata Kafka reader job.
        """
    )

    # Branch: abort if metadata not ready
    abort_no_metadata = EmptyOperator(task_id="abort_no_metadata")

    # ── TASK 1: Determine delta cutoff timestamp ──
    get_delta_cutoff = PythonOperator(
        task_id="get_delta_cutoff",
        python_callable=get_delta_cutoff_ts,
        provide_context=True,
        doc_md="Reads last successful Pipeline 2 run from hr_metadata to determine delta window."
    )

    # ── TASK 2: Launch Pipeline 2 on Dataflow ──
    # Replaces: IICS 2nd pipeline task execution via Autosys
    launch_pipeline2 = DataflowStartFlexTemplateOperator(
        task_id="launch_pipeline2_parse_delta",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName":       f"hrdata-pipeline2-{{{{ ds_nodash }}}}",
                "containerSpecGcsPath": f"{GCS_BUCKET}/templates/pipeline2_parse_delta.json",
                "parameters": {
                    "project":          PROJECT_ID,
                    "bq_dataset":       DATASET_ID,
                    "pipeline_run_id":  "{{ run_id }}",
                    "delta_cutoff_ts":  "{{ ti.xcom_pull(key='delta_cutoff_ts') }}",
                    "temp_location":    TEMP_LOCATION,
                    "service_account_email": DATAFLOW_SA,
                },
                "environment": {
                    "tempLocation": TEMP_LOCATION,
                    "maxWorkers":   20,
                    "machineType":  "n1-standard-4",
                }
            }
        },
        wait_until_finish=True,   # Block until Dataflow job completes (like Autosys wait)
        doc_md="Runs Pipeline 2: hr_raw → JSON parse + delta filter → hr_staging"
    )

    # ── TASK 3: Mark Pipeline 2 as completed in metadata ──
    mark_p2_complete = PythonOperator(
        task_id="mark_pipeline2_complete",
        python_callable=write_pipeline_metadata,
        op_kwargs={"pipeline_name": "PIPELINE_2_PARSE_DELTA", "status": "COMPLETED"},
        provide_context=True,
    )

    # ── TASK 4: Launch Pipeline 3 (SCD2) on Dataflow ──
    launch_pipeline3 = DataflowStartFlexTemplateOperator(
        task_id="launch_pipeline3_scd2",
        project_id=PROJECT_ID,
        location=REGION,
        body={
            "launchParameter": {
                "jobName":       f"hrdata-pipeline3-{{{{ ds_nodash }}}}",
                "containerSpecGcsPath": f"{GCS_BUCKET}/templates/pipeline3_scd2.json",
                "parameters": {
                    "project":          PROJECT_ID,
                    "bq_dataset":       DATASET_ID,
                    "pipeline_run_id":  "{{ run_id }}",
                    "temp_location":    TEMP_LOCATION,
                    "service_account_email": DATAFLOW_SA,
                },
                "environment": {
                    "tempLocation": TEMP_LOCATION,
                    "maxWorkers":   30,
                    "machineType":  "n1-highmem-4",  # More memory for JOIN operations
                }
            }
        },
        wait_until_finish=True,
        doc_md="Runs Pipeline 3: hr_staging + hr_master → SCD2 logic → hr_master"
    )

    # ── TASK 5: BigQuery MERGE — finalize SCD2 UPDATE closures ──
    # Dataflow appended UPDATE_CLOSE rows; this MERGE step removes the old 'current' versions
    # This is necessary because BQ doesn't support row-level UPDATE in streaming inserts
    bq_merge_scd2 = BigQueryInsertJobOperator(
        task_id="bq_merge_scd2_updates",
        project_id=PROJECT_ID,
        configuration={
            "query": {
                "query": f"""
                    -- Finalize SCD2 UPDATE closures
                    -- For any emplid that has BOTH an UPDATE_CLOSE and UPDATE_OPEN row
                    -- from today's run, mark the OLD current row as not current.
                    MERGE `{PROJECT_ID}.{DATASET_ID}.hr_master` AS target
                    USING (
                        -- Find all rows that should be closed (replaced by new version)
                        SELECT DISTINCT emplid, scd_effective_end, master_insert_ts
                        FROM `{PROJECT_ID}.{DATASET_ID}.hr_master`
                        WHERE dml_action = 'UPDATE_CLOSE'
                          AND DATE(master_insert_ts) = CURRENT_DATE()
                    ) AS source
                    ON target.emplid = source.emplid
                       AND target.is_current = TRUE
                       AND target.dml_action != 'UPDATE_CLOSE'
                       AND target.dml_action != 'UPDATE_OPEN'
                    WHEN MATCHED THEN
                        UPDATE SET
                            is_current       = FALSE,
                            scd_effective_end = source.scd_effective_end,
                            dml_action        = 'UPDATE_CLOSED'
                """,
                "useLegacySql": False,
            }
        },
        doc_md="Merges SCD2 update closures — sets is_current=FALSE on superseded records."
    )

    # ── TASK 6: Data quality checks ──
    dq_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
        provide_context=True,
        doc_md="Validates hr_master: no duplicate current records, no null SCD dates, etc."
    )

    # ── TASK 7: Mark full pipeline as complete ──
    mark_done = PythonOperator(
        task_id="mark_pipeline_complete",
        python_callable=write_pipeline_metadata,
        op_kwargs={"pipeline_name": "HRDATA_FULL_PIPELINE", "status": "COMPLETED"},
        provide_context=True,
    )

    # ── TASK 8: Refresh BigQuery materialized views (optional but recommended) ──
    refresh_views = BigQueryInsertJobOperator(
        task_id="refresh_current_employees_view",
        project_id=PROJECT_ID,
        configuration={
            "query": {
                "query": f"""
                    CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET_ID}.hr_current_employees`
                    AS
                    SELECT *
                    FROM `{PROJECT_ID}.{DATASET_ID}.hr_master`
                    WHERE is_current = TRUE
                      AND is_deleted = FALSE
                """,
                "useLegacySql": False,
            }
        },
        doc_md="Rebuilds the current-employees convenience table from hr_master."
    )

    # ==========================================================================
    # DAG DEPENDENCY CHAIN
    # Replaces: Autosys job dependency chain
    # ==========================================================================

    # check_metadata → (branch) → get_delta_cutoff OR abort
    check_metadata >> [get_delta_cutoff, abort_no_metadata]

    # Main pipeline chain
    (
        get_delta_cutoff
        >> launch_pipeline2
        >> mark_p2_complete
        >> launch_pipeline3
        >> bq_merge_scd2
        >> dq_checks
        >> mark_done
        >> refresh_views
    )

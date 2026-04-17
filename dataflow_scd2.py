"""
pipeline3_scd2/dataflow_scd2.py
================================
PIPELINE 3: hr_staging + hr_master → SCD2 logic → hr_master (updated)
Replaces: IICS Pipeline 3 with SCD2 + Router transformation

What it does:
  1. Reads hr_staging (new/changed records) AND hr_master (current active records)
  2. Joins them on emplid
  3. Router logic determines DML action:
     - INSERT  → emplid exists in staging but NOT in master (new employee)
     - UPDATE  → emplid exists in both, but MD5(all fields) differs (data changed)
     - DELETE  → emplid exists in master but NOT in staging + employee is TERMINATED
  4. For UPDATE: closes old record (sets scd_effective_end, is_current=False)
             and inserts new version (new scd_effective_start, is_current=True)
  5. Writes all results back to hr_master

This is a BATCH pipeline — run daily after Pipeline 2 completes.

Run locally:
  python pipeline3_scd2/dataflow_scd2.py \
    --runner=DirectRunner \
    --project=hrdata-gcp-project \
    --pipeline_run_id="test_run_001"

Deploy to Dataflow:
  python pipeline3_scd2/dataflow_scd2.py \
    --runner=DataflowRunner \
    --project=hrdata-gcp-project \
    --region=us-central1 \
    --temp_location=gs://hrdata-pipeline-bucket/dataflow-temp \
    --staging_location=gs://hrdata-pipeline-bucket/dataflow-staging \
    --pipeline_run_id="airflow_run_20240115" \
    --service_account_email=hrdata-sa@hrdata-gcp-project.iam.gserviceaccount.com
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io import ReadFromBigQuery, WriteToBigQuery
from apache_beam.io.gcp.bigquery import BigQueryDisposition
import hashlib
import json
import logging
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# All business fields used in MD5 hash — equivalent to your 180 fields
# MD5 change detection: if hash differs between master and staging → UPDATE
SCD2_HASH_FIELDS = [
    "first_name", "last_name", "middle_name", "date_of_birth", "gender",
    "national_id", "marital_status", "nationality", "employee_status",
    "hire_date", "termination_date", "job_code", "job_title", "business_unit",
    "department_id", "department_name", "location_code", "location_name",
    "company_code", "annual_salary", "currency_code", "pay_frequency", "grade",
    "manager_id", "manager_name", "org_level_1", "org_level_2", "org_level_3",
    "work_email", "work_phone", "home_address_line1", "home_city", "home_state",
    "home_country", "home_postal_code", "benefit_plan", "union_code",
    "flsa_status", "fte", "work_schedule", "cost_center", "project_code",
]


# =============================================================================
# Helper: Compute MD5 hash of business fields
# Replaces: MD5(concat of all 180 fields) in your IICS Router condition
# =============================================================================
def compute_record_hash(row: dict) -> str:
    """
    Computes MD5 of all business fields.
    If this hash changes between master and staging → UPDATE row.
    Exactly mirrors: MD5(CONCAT(field1, field2, ... field180)) in IICS.
    """
    values = [str(row.get(f, "") or "") for f in SCD2_HASH_FIELDS]
    flat   = "|".join(values)
    return hashlib.md5(flat.encode("utf-8")).hexdigest()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


# =============================================================================
# Pipeline options
# =============================================================================
class SCD2Options(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--project",      default="hrdata-gcp-project")
        parser.add_argument("--bq_dataset",   default="hrdata")
        parser.add_argument("--pipeline_run_id", required=True)


# =============================================================================
# Transform: Router
# Replaces: IICS Router Transformation with 3 output groups
# =============================================================================
class RouterTransformation(beam.DoFn):
    """
    Joins staging (new) and master (existing) records and routes each to:
      - INSERT  group: new employee (emplid only in staging)
      - UPDATE  group: existing employee with changed data (MD5 differs)
      - DELETE  group: employee terminated / removed from staging

    Tagged outputs mirror your IICS Router's 3 output groups.
    """

    INSERT_TAG = "insert"
    UPDATE_TAG = "update"
    DELETE_TAG = "delete"

    def __init__(self, run_id: str):
        self.run_id = run_id

    def process(self, element):
        emplid, records = element
        staging_rows = records.get("staging", [])
        master_rows  = records.get("master",  [])

        # Get latest staging and current master records
        staging_row = staging_rows[0] if staging_rows else None
        master_row  = master_rows[0]  if master_rows  else None

        now = now_iso()

        # ── ROUTER CONDITION 1: INSERT ─────────────────────────────────────
        # "emplid is NULL in MASTER and NOT NULL in staging" (your IICS condition)
        # → New employee — no master record exists
        if staging_row is not None and master_row is None:
            new_row = {
                **staging_row,
                "scd_effective_start": staging_row.get("last_modified_date", now),
                "scd_effective_end":   None,     # NULL = currently active
                "is_current":          True,
                "is_deleted":          False,
                "record_hash":         compute_record_hash(staging_row),
                "dml_action":          "INSERT",
                "master_insert_ts":    now,
            }
            yield beam.pvalue.TaggedOutput(self.INSERT_TAG, new_row)

        # ── ROUTER CONDITION 2: UPDATE ─────────────────────────────────────
        # "MD5 of all fields differs between master and staging + same emplid"
        # → Employee record changed — close old SCD2 row, open new version
        elif staging_row is not None and master_row is not None:
            staging_hash = compute_record_hash(staging_row)
            master_hash  = master_row.get("record_hash", "")

            if staging_hash != master_hash:
                # Close the old version (set end date, is_current=False)
                closed_row = {
                    **master_row,
                    "scd_effective_end": staging_row.get("last_modified_date", now),
                    "is_current":        False,
                    "dml_action":        "UPDATE_CLOSE",
                    "master_insert_ts":  now,
                }
                # Open new version with updated data
                new_version = {
                    **staging_row,
                    "scd_effective_start": staging_row.get("last_modified_date", now),
                    "scd_effective_end":   None,
                    "is_current":          True,
                    "is_deleted":          False,
                    "record_hash":         staging_hash,
                    "dml_action":          "UPDATE_OPEN",
                    "master_insert_ts":    now,
                }
                yield beam.pvalue.TaggedOutput(self.UPDATE_TAG, closed_row)
                yield beam.pvalue.TaggedOutput(self.UPDATE_TAG, new_version)
            # else: no change — MD5 same, skip

        # ── ROUTER CONDITION 3: DELETE ─────────────────────────────────────
        # "emplid is NULL in TMP2 (staging)" = employee not in today's delta
        # + employee_status = TERMINATED in master → soft delete
        elif staging_row is None and master_row is not None:
            # Only soft-delete if terminated (not just absent from today's delta)
            if master_row.get("employee_status") == "TERMINATED":
                deleted_row = {
                    **master_row,
                    "scd_effective_end": now,
                    "is_current":        False,
                    "is_deleted":        True,
                    "dml_action":        "DELETE",
                    "master_insert_ts":  now,
                }
                yield beam.pvalue.TaggedOutput(self.DELETE_TAG, deleted_row)


# =============================================================================
# BigQuery schema for hr_master
# =============================================================================
HR_MASTER_SCHEMA = {
    "fields": [
        # All staging fields
        {"name": "emplid",              "type": "STRING",    "mode": "REQUIRED"},
        {"name": "last_modified_date",  "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "first_name",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "last_name",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "middle_name",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "date_of_birth",       "type": "DATE",      "mode": "NULLABLE"},
        {"name": "gender",              "type": "STRING",    "mode": "NULLABLE"},
        {"name": "national_id",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "marital_status",      "type": "STRING",    "mode": "NULLABLE"},
        {"name": "nationality",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "employee_status",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "hire_date",           "type": "DATE",      "mode": "NULLABLE"},
        {"name": "termination_date",    "type": "DATE",      "mode": "NULLABLE"},
        {"name": "job_code",            "type": "STRING",    "mode": "NULLABLE"},
        {"name": "job_title",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "business_unit",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "department_id",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "department_name",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "location_code",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "location_name",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "company_code",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "annual_salary",       "type": "FLOAT64",   "mode": "NULLABLE"},
        {"name": "currency_code",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "pay_frequency",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "grade",               "type": "STRING",    "mode": "NULLABLE"},
        {"name": "manager_id",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "manager_name",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "org_level_1",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "org_level_2",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "org_level_3",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "work_email",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "work_phone",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "home_address_line1",  "type": "STRING",    "mode": "NULLABLE"},
        {"name": "home_city",           "type": "STRING",    "mode": "NULLABLE"},
        {"name": "home_state",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "home_country",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "home_postal_code",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "benefit_plan",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "union_code",          "type": "STRING",    "mode": "NULLABLE"},
        {"name": "flsa_status",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "fte",                 "type": "FLOAT64",   "mode": "NULLABLE"},
        {"name": "work_schedule",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "cost_center",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "project_code",        "type": "STRING",    "mode": "NULLABLE"},
        {"name": "pipeline_run_id",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "staging_timestamp",   "type": "TIMESTAMP", "mode": "NULLABLE"},
        # SCD2 columns
        {"name": "scd_effective_start", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "scd_effective_end",   "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "is_current",          "type": "BOOLEAN",   "mode": "REQUIRED"},
        {"name": "is_deleted",          "type": "BOOLEAN",   "mode": "REQUIRED"},
        {"name": "record_hash",         "type": "STRING",    "mode": "REQUIRED"},
        {"name": "dml_action",          "type": "STRING",    "mode": "REQUIRED"},
        {"name": "master_insert_ts",    "type": "TIMESTAMP", "mode": "REQUIRED"},
    ]
}


# =============================================================================
# Main pipeline
# =============================================================================
def run():
    options     = SCD2Options()
    custom_opts = options.view_as(SCD2Options)

    project  = custom_opts.project
    dataset  = custom_opts.bq_dataset
    run_id   = custom_opts.pipeline_run_id

    logger.info(f"Pipeline 3 (SCD2) starting | run_id: {run_id}")

    with beam.Pipeline(options=options) as pipeline:

        # ── Source 1: hr_staging (today's delta records) ──
        staging = (
            pipeline
            | "ReadStaging" >> ReadFromBigQuery(
                table=f"{project}:{dataset}.hr_staging",
                use_standard_sql=True,
            )
            | "KeyStagingByEmplid" >> beam.Map(
                lambda r: (r["emplid"], r)
            )
        )

        # ── Source 2: hr_master (current active records only) ──
        master = (
            pipeline
            | "ReadMaster" >> ReadFromBigQuery(
                query=f"""
                    SELECT * FROM `{project}.{dataset}.hr_master`
                    WHERE is_current = TRUE
                """,
                use_standard_sql=True,
                gcs_location=f"gs://hrdata-pipeline-bucket/dataflow-temp",
            )
            | "KeyMasterByEmplid" >> beam.Map(
                lambda r: (r["emplid"], r)
            )
        )

        # ── Join staging and master on emplid (CoGroupByKey = SQL JOIN) ──
        # This replaces: SELECT s.*, m.* FROM TMP2 s FULL OUTER JOIN MASTER m ON s.emplid=m.emplid
        joined = (
            {"staging": staging, "master": master}
            | "CoGroupByEmplid" >> beam.CoGroupByKey()
        )

        # ── Apply Router Transformation ──
        # Outputs 3 tagged PCollections: insert, update, delete
        routed = (
            joined
            | "Router" >> beam.ParDo(
                RouterTransformation(run_id=run_id)
            ).with_outputs(
                RouterTransformation.INSERT_TAG,
                RouterTransformation.UPDATE_TAG,
                RouterTransformation.DELETE_TAG,
            )
        )

        inserts = routed[RouterTransformation.INSERT_TAG]
        updates = routed[RouterTransformation.UPDATE_TAG]
        deletes = routed[RouterTransformation.DELETE_TAG]

        # ── Write INSERT group → hr_master (new employees) ──
        inserts | "WriteInserts" >> WriteToBigQuery(
            table=f"{project}:{dataset}.hr_master",
            schema=HR_MASTER_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

        # ── Write UPDATE group → hr_master ──
        # UPDATE_CLOSE rows: need to UPDATE existing rows (use BQ MERGE via SQL)
        # For Dataflow, we append both closed + new version rows and use a
        # post-pipeline BQ MERGE to finalize the close (see airflow DAG)
        updates | "WriteUpdates" >> WriteToBigQuery(
            table=f"{project}:{dataset}.hr_master",
            schema=HR_MASTER_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

        # ── Write DELETE group → hr_master (soft deletes) ──
        deletes | "WriteDeletes" >> WriteToBigQuery(
            table=f"{project}:{dataset}.hr_master",
            schema=HR_MASTER_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

    logger.info("Pipeline 3 (SCD2) completed")


if __name__ == "__main__":
    run()

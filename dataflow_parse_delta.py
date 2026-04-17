"""
pipeline2_parse_delta/dataflow_parse_delta.py
==============================================
PIPELINE 2: hr_raw → parse JSON + delta filter → hr_staging
Replaces: IICS Pipeline 2 with Hierarchy Parser + last_modified_date delta logic

What it does:
  1. Reads from hr_raw BigQuery table (only rows newer than last run = delta)
  2. Parses the nested JSON payload (replaces your IICS Hierarchy Parser transformation)
  3. Flattens all nested fields into columns
  4. Filters to only records modified after a given cutoff timestamp (delta logic)
  5. Writes to hr_staging BigQuery table

This is a BATCH pipeline (not streaming) — run once daily by Airflow.

Run locally:
  python pipeline2_parse_delta/dataflow_parse_delta.py \
    --runner=DirectRunner \
    --project=hrdata-gcp-project \
    --delta_cutoff_ts="2024-01-01T00:00:00Z" \
    --pipeline_run_id="test_run_001"

Deploy to Dataflow:
  python pipeline2_parse_delta/dataflow_parse_delta.py \
    --runner=DataflowRunner \
    --project=hrdata-gcp-project \
    --region=us-central1 \
    --temp_location=gs://hrdata-pipeline-bucket/dataflow-temp \
    --staging_location=gs://hrdata-pipeline-bucket/dataflow-staging \
    --delta_cutoff_ts="2024-01-15T00:00:00Z" \
    --pipeline_run_id="airflow_run_20240115" \
    --service_account_email=hrdata-sa@hrdata-gcp-project.iam.gserviceaccount.com
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io import ReadFromBigQuery, WriteToBigQuery
from apache_beam.io.gcp.bigquery import BigQueryDisposition
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# =============================================================================
# Pipeline options
# =============================================================================
class ParseDeltaOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--project",
            default="hrdata-gcp-project"
        )
        parser.add_argument(
            "--delta_cutoff_ts",
            required=True,
            help="ISO timestamp — only process records with last_modified_date > this value. "
                 "Replaces the 'last modified date filter' in your IICS Pipeline 2."
        )
        parser.add_argument(
            "--pipeline_run_id",
            required=True,
            help="Airflow run ID for lineage tracking"
        )
        parser.add_argument(
            "--bq_dataset",
            default="hrdata",
            help="BigQuery dataset name"
        )


# =============================================================================
# Transform: Hierarchy Parser
# Replaces IICS Hierarchy Parser transformation
# Flattens deeply nested JSON into a flat row (matching hr_staging schema)
# =============================================================================
class HierarchyParser(beam.DoFn):
    """
    Parses the nested HR JSON payload.
    Equivalent to the IICS Hierarchy Parser you used in Pipeline 2.

    Input row has 'raw_payload' field containing the full JSON from Pub/Sub.
    Output is a flattened dict matching hr_staging schema.
    """

    def __init__(self, pipeline_run_id: str):
        self.pipeline_run_id = pipeline_run_id

    def process(self, row):
        try:
            payload = json.loads(row["raw_payload"])
            emp     = payload.get("employeeData", {})

            # Safe nested field accessor
            def get(obj, *keys, default=None):
                for k in keys:
                    if obj is None:
                        return default
                    obj = obj.get(k)
                return obj if obj is not None else default

            # ── Extract every nested field ─────────────────────────────────
            # This is what your Hierarchy Parser did — traverse JSON tree
            # and map each path to a flat column

            core   = emp.get("coreIdentity", {})
            person = emp.get("personalInfo", {})
            job    = emp.get("employmentInfo", {})
            comp   = emp.get("compensationInfo", {})
            org    = emp.get("orgHierarchy", {})
            contact= emp.get("contactInfo", {})
            benefit= emp.get("benefitsInfo", {})

            last_modified_raw = get(core, "lastModifiedDate")
            if last_modified_raw is None:
                logger.warning(f"Missing lastModifiedDate in message {row.get('message_id')}")
                return  # Skip record

            # Normalize timestamp — remove trailing Z for BQ
            last_modified_ts = last_modified_raw.rstrip("Z")

            # Build flat staging row (180 fields → mapped to columns)
            staging_row = {
                # Core identity
                "emplid":              get(core, "emplid"),
                "last_modified_date":  last_modified_ts,

                # Personal
                "first_name":          get(person, "firstName"),
                "last_name":           get(person, "lastName"),
                "middle_name":         get(person, "middleName"),
                "date_of_birth":       get(person, "dateOfBirth"),
                "gender":              get(person, "gender"),
                "national_id":         get(person, "nationalId"),
                "marital_status":      get(person, "maritalStatus"),
                "nationality":         get(person, "nationality"),

                # Employment
                "employee_status":     get(job, "employeeStatus"),
                "hire_date":           get(job, "hireDate"),
                "termination_date":    get(job, "terminationDate"),
                "job_code":            get(job, "jobCode"),
                "job_title":           get(job, "jobTitle"),
                "business_unit":       get(job, "businessUnit"),
                "department_id":       get(job, "departmentId"),
                "department_name":     get(job, "departmentName"),
                "location_code":       get(job, "locationCode"),
                "location_name":       get(job, "locationName"),
                "company_code":        get(job, "companyCode"),
                "flsa_status":         get(job, "flsaStatus"),
                "fte":                 get(job, "fte"),
                "work_schedule":       get(job, "workSchedule"),

                # Compensation
                "annual_salary":       get(comp, "annualSalary"),
                "currency_code":       get(comp, "currencyCode"),
                "pay_frequency":       get(comp, "payFrequency"),
                "grade":               get(comp, "grade"),
                "cost_center":         get(comp, "costCenter"),
                "project_code":        get(comp, "projectCode"),

                # Org hierarchy (replaces hierarchy levels your parser extracted)
                "manager_id":          get(org, "managerId"),
                "manager_name":        get(org, "managerName"),
                "org_level_1":         get(org, "orgLevel1"),
                "org_level_2":         get(org, "orgLevel2"),
                "org_level_3":         get(org, "orgLevel3"),

                # Contact
                "work_email":          get(contact, "workEmail"),
                "work_phone":          get(contact, "workPhone"),
                "home_address_line1":  get(contact, "homeAddressLine1"),
                "home_city":           get(contact, "homeCity"),
                "home_state":          get(contact, "homeState"),
                "home_country":        get(contact, "homeCountry"),
                "home_postal_code":    get(contact, "homePostalCode"),

                # Benefits
                "benefit_plan":        get(benefit, "benefitPlan"),
                "union_code":          get(benefit, "unionCode"),

                # Pipeline tracking
                "pipeline_run_id":     self.pipeline_run_id,
                "staging_timestamp":   datetime.utcnow().isoformat(),
            }

            # Validate primary key — emplid is required
            if not staging_row["emplid"]:
                logger.error(f"Missing emplid in message {row.get('message_id')} — skipping")
                return

            yield staging_row

        except (json.JSONDecodeError, KeyError) as e:
            logger.error(f"Parse error on message {row.get('message_id', 'unknown')}: {e}")


# =============================================================================
# Transform: Delta filter
# Replaces: "WHERE last_modified_date > :last_run_date" in IICS Pipeline 2
# =============================================================================
class DeltaFilter(beam.DoFn):
    """
    Filters records to only those modified after the cutoff timestamp.
    This replicates the last_modified_date delta logic from your IICS pipeline.
    """

    def __init__(self, cutoff_ts: str):
        # Parse cutoff timestamp once
        self.cutoff_ts = cutoff_ts.rstrip("Z")

    def process(self, row):
        lmd = row.get("last_modified_date", "")
        if lmd and lmd > self.cutoff_ts:
            yield row
        else:
            # Record is older than cutoff — skip (not a delta record)
            pass


# =============================================================================
# BigQuery staging schema (matches 02_create_bq_schemas.py hr_staging)
# =============================================================================
HR_STAGING_SCHEMA = {
    "fields": [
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
    ]
}


# =============================================================================
# Main pipeline
# =============================================================================
def run():
    options     = ParseDeltaOptions()
    custom_opts = options.view_as(ParseDeltaOptions)

    project    = custom_opts.project
    dataset    = custom_opts.bq_dataset
    cutoff_ts  = custom_opts.delta_cutoff_ts
    run_id     = custom_opts.pipeline_run_id

    # BQ read query — only fetch rows newer than cutoff (cost optimization)
    # This pushes the delta filter to BQ scan, not Dataflow
    bq_read_query = f"""
        SELECT *
        FROM `{project}.{dataset}.hr_raw`
        WHERE ingestion_timestamp > TIMESTAMP('{cutoff_ts}')
        ORDER BY ingestion_timestamp
    """

    logger.info(f"Pipeline 2 starting | cutoff: {cutoff_ts} | run_id: {run_id}")

    with beam.Pipeline(options=options) as pipeline:

        # ── Step 1: Read delta records from hr_raw ──
        # ReadFromBigQuery handles partitioned table scans efficiently
        raw_rows = (
            pipeline
            | "ReadFromHRRaw" >> ReadFromBigQuery(
                query=bq_read_query,
                use_standard_sql=True,
                gcs_location=f"gs://hrdata-pipeline-bucket/dataflow-temp",
            )
        )

        # ── Step 2: Parse JSON payloads (Hierarchy Parser equivalent) ──
        parsed_rows = (
            raw_rows
            | "HierarchyParser" >> beam.ParDo(
                HierarchyParser(pipeline_run_id=run_id)
            )
        )

        # ── Step 3: Apply delta filter on last_modified_date ──
        # Double-ensures only delta records pass through
        delta_rows = (
            parsed_rows
            | "DeltaFilter" >> beam.ParDo(
                DeltaFilter(cutoff_ts=cutoff_ts)
            )
        )

        # ── Step 4: Deduplicate by emplid (keep latest per employee) ──
        # If same emplid appears multiple times in today's batch, keep latest
        deduped_rows = (
            delta_rows
            | "KeyByEmplid"       >> beam.Map(lambda r: (r["emplid"], r))
            | "GroupByEmplid"     >> beam.GroupByKey()
            | "KeepLatestPerEmpl" >> beam.Map(
                lambda kv: max(kv[1], key=lambda r: r.get("last_modified_date", ""))
            )
        )

        # ── Step 5: Write to hr_staging ──
        # WRITE_TRUNCATE — staging is replaced each run (fresh delta batch)
        deduped_rows | "WriteToStaging" >> WriteToBigQuery(
            table=f"{project}:{dataset}.hr_staging",
            schema=HR_STAGING_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_TRUNCATE,  # Replace staging each run
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

    logger.info("Pipeline 2 (Parse + Delta) completed")


if __name__ == "__main__":
    run()

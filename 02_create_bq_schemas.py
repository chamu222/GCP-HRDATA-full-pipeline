"""
02_create_bq_schemas.py
Creates all 4 BigQuery tables needed for the HRDATA pipeline:
  - hr_raw       → replaces TMP1 (raw Kafka messages, append-only)
  - hr_staging   → replaces TMP2 (parsed + delta filtered)
  - hr_master    → replaces MASTER table (SCD2 with full history)
  - hr_metadata  → replaces Autosys dependency SQL table

Run: python setup/02_create_bq_schemas.py
"""

from google.cloud import bigquery

# ---- CONFIGURATION ----
PROJECT_ID  = "project-2b3ad53d-9333-487e-a4a"
DATASET_ID  = "hrdata"
LOCATION    = "US"
# -----------------------

client = bigquery.Client(project=PROJECT_ID)
dataset_ref = f"{PROJECT_ID}.{DATASET_ID}"


# =============================================================================
# TABLE 1: hr_raw
# Equivalent to TMP1 — raw messages from Pub/Sub, stored as-is
# Append-only, never truncated (history preserved like your original design)
# =============================================================================
hr_raw_schema = [
    bigquery.SchemaField("message_id",        "STRING",    mode="REQUIRED", description="Pub/Sub message ID"),
    bigquery.SchemaField("publish_timestamp", "TIMESTAMP", mode="REQUIRED", description="When Pub/Sub received the message"),
    bigquery.SchemaField("raw_payload",       "STRING",    mode="REQUIRED", description="Full JSON string from Kafka/Pub/Sub"),
    bigquery.SchemaField("ingestion_timestamp","TIMESTAMP",mode="REQUIRED", description="When Dataflow wrote this row"),
    bigquery.SchemaField("source_partition",  "STRING",    mode="NULLABLE", description="Kafka partition (metadata)"),
    bigquery.SchemaField("source_offset",     "INTEGER",   mode="NULLABLE", description="Kafka offset (metadata)"),
]

hr_raw_table = bigquery.Table(f"{dataset_ref}.hr_raw", schema=hr_raw_schema)
hr_raw_table.description = "Raw HR event messages from Pub/Sub. Append-only history table (replaces TMP1)."
# Partition by ingestion date for cost-efficient queries
hr_raw_table.time_partitioning = bigquery.TimePartitioning(
    type_=bigquery.TimePartitioningType.DAY,
    field="ingestion_timestamp"
)
hr_raw_table.clustering_fields = ["ingestion_timestamp"]

client.create_table(hr_raw_table, exists_ok=True)
print("✓ Created: hr_raw")


# =============================================================================
# TABLE 2: hr_staging
# Equivalent to TMP2 — parsed JSON, flattened fields, delta-filtered rows
# Only rows with last_modified_date > last run date land here
# =============================================================================
hr_staging_schema = [
    # Core identity
    bigquery.SchemaField("emplid",               "STRING",    mode="REQUIRED", description="Employee ID (primary key)"),
    bigquery.SchemaField("last_modified_date",   "TIMESTAMP", mode="REQUIRED", description="Last change timestamp — used for delta"),

    # Personal info
    bigquery.SchemaField("first_name",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("last_name",            "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("middle_name",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("date_of_birth",        "DATE",      mode="NULLABLE"),
    bigquery.SchemaField("gender",               "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("national_id",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("marital_status",       "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("nationality",          "STRING",    mode="NULLABLE"),

    # Employment info
    bigquery.SchemaField("employee_status",      "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("hire_date",            "DATE",      mode="NULLABLE"),
    bigquery.SchemaField("termination_date",     "DATE",      mode="NULLABLE"),
    bigquery.SchemaField("job_code",             "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("job_title",            "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("business_unit",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("department_id",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("department_name",      "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("location_code",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("location_name",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("company_code",         "STRING",    mode="NULLABLE"),

    # Compensation
    bigquery.SchemaField("annual_salary",        "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("currency_code",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("pay_frequency",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("grade",                "STRING",    mode="NULLABLE"),

    # Manager / org hierarchy
    bigquery.SchemaField("manager_id",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("manager_name",         "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("org_level_1",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("org_level_2",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("org_level_3",          "STRING",    mode="NULLABLE"),

    # Contact
    bigquery.SchemaField("work_email",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("work_phone",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("home_address_line1",   "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("home_city",            "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("home_state",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("home_country",         "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("home_postal_code",     "STRING",    mode="NULLABLE"),

    # Benefit / other
    bigquery.SchemaField("benefit_plan",         "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("union_code",           "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("flsa_status",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("fte",                  "FLOAT64",   mode="NULLABLE"),
    bigquery.SchemaField("work_schedule",        "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("cost_center",          "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("project_code",         "STRING",    mode="NULLABLE"),

    # Pipeline metadata
    bigquery.SchemaField("pipeline_run_id",      "STRING",    mode="NULLABLE", description="Airflow run ID"),
    bigquery.SchemaField("staging_timestamp",    "TIMESTAMP", mode="NULLABLE", description="When Dataflow wrote to staging"),
]

hr_staging_table = bigquery.Table(f"{dataset_ref}.hr_staging", schema=hr_staging_schema)
hr_staging_table.description = "Parsed and delta-filtered HR records (replaces TMP2). Only changed rows since last run."
hr_staging_table.time_partitioning = bigquery.TimePartitioning(
    type_=bigquery.TimePartitioningType.DAY,
    field="last_modified_date"
)
hr_staging_table.clustering_fields = ["emplid", "last_modified_date"]

client.create_table(hr_staging_table, exists_ok=True)
print("✓ Created: hr_staging")


# =============================================================================
# TABLE 3: hr_master
# Equivalent to MASTER table — full SCD Type 2 history
# Each row = one version of an employee record
# =============================================================================
# Take all staging fields plus SCD2 lifecycle columns
hr_master_schema = hr_staging_schema + [
    bigquery.SchemaField("scd_effective_start", "TIMESTAMP", mode="REQUIRED", description="When this version became active"),
    bigquery.SchemaField("scd_effective_end",   "TIMESTAMP", mode="NULLABLE", description="When this version was superseded (NULL = current)"),
    bigquery.SchemaField("is_current",          "BOOLEAN",   mode="REQUIRED", description="True = active record"),
    bigquery.SchemaField("is_deleted",          "BOOLEAN",   mode="REQUIRED", description="True = employee left / soft-deleted"),
    bigquery.SchemaField("record_hash",         "STRING",    mode="REQUIRED", description="MD5 of all 180 business fields — change detection"),
    bigquery.SchemaField("dml_action",          "STRING",    mode="REQUIRED", description="INSERT / UPDATE / DELETE"),
    bigquery.SchemaField("master_insert_ts",    "TIMESTAMP", mode="REQUIRED", description="When Dataflow wrote to master"),
]

hr_master_table = bigquery.Table(f"{dataset_ref}.hr_master", schema=hr_master_schema)
hr_master_table.description = "SCD Type 2 master employee table. Full history of all changes (replaces MASTER SQL table)."
hr_master_table.time_partitioning = bigquery.TimePartitioning(
    type_=bigquery.TimePartitioningType.DAY,
    field="scd_effective_start"
)
hr_master_table.clustering_fields = ["emplid", "is_current"]

client.create_table(hr_master_table, exists_ok=True)
print("✓ Created: hr_master")


# =============================================================================
# TABLE 4: hr_metadata
# Equivalent to the Autosys dependency job's SQL target
# Tracks pipeline run status — used by Airflow as a sensor
# =============================================================================
hr_metadata_schema = [
    bigquery.SchemaField("run_id",          "STRING",    mode="REQUIRED", description="Airflow DAG run ID"),
    bigquery.SchemaField("pipeline_name",   "STRING",    mode="REQUIRED", description="Which pipeline completed"),
    bigquery.SchemaField("status",          "STRING",    mode="REQUIRED", description="STARTED / COMPLETED / FAILED"),
    bigquery.SchemaField("records_read",    "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("records_written", "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("delta_cutoff_ts", "TIMESTAMP", mode="NULLABLE", description="Last modified date threshold used"),
    bigquery.SchemaField("event_timestamp", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("error_message",   "STRING",    mode="NULLABLE"),
]

hr_metadata_table = bigquery.Table(f"{dataset_ref}.hr_metadata", schema=hr_metadata_schema)
hr_metadata_table.description = "Pipeline run metadata (replaces Autosys dependency job target SQL table)."

client.create_table(hr_metadata_table, exists_ok=True)
print("✓ Created: hr_metadata")


print("")
print("======================================")
print("All BigQuery tables created successfully!")
print(f"Dataset: {dataset_ref}")
print("")
print("Tables:")
print("  hrdata.hr_raw       — Raw Pub/Sub messages (TMP1)")
print("  hrdata.hr_staging   — Parsed + delta (TMP2)")
print("  hrdata.hr_master    — SCD2 master table")
print("  hrdata.hr_metadata  — Pipeline run tracking")
print("======================================")

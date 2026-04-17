"""
pipeline1_raw_ingest/dataflow_raw_ingest.py
============================================
PIPELINE 1: Pub/Sub → BigQuery hr_raw
Replaces: Kafka → IICS mapping → TMP1

What it does:
  1. Reads JSON messages from Pub/Sub hr-events subscription (streaming)
  2. Extracts message_id, publish_timestamp, and raw_payload as-is
  3. Writes to BigQuery hr_raw table (append-only, never truncates = history preserved)
  4. Also writes backup to GCS as JSONL files partitioned by date

This mirrors your TMP1 design — raw messages stored without modification,
maintaining full history without truncation.

Run locally (DirectRunner for testing):
  python pipeline1_raw_ingest/dataflow_raw_ingest.py \
    --runner=DirectRunner \
    --project=hrdata-gcp-project \
    --pubsub_subscription=projects/hrdata-gcp-project/subscriptions/hr-events-raw-sub \
    --bq_table=hrdata-gcp-project:hrdata.hr_raw \
    --gcs_bucket=gs://hrdata-pipeline-bucket \
    --streaming

Deploy to Dataflow (DataflowRunner):
  python pipeline1_raw_ingest/dataflow_raw_ingest.py \
    --runner=DataflowRunner \
    --project=hrdata-gcp-project \
    --region=us-central1 \
    --temp_location=gs://hrdata-pipeline-bucket/dataflow-temp \
    --staging_location=gs://hrdata-pipeline-bucket/dataflow-staging \
    --pubsub_subscription=projects/hrdata-gcp-project/subscriptions/hr-events-raw-sub \
    --bq_table=hrdata-gcp-project:hrdata.hr_raw \
    --gcs_bucket=gs://hrdata-pipeline-bucket \
    --streaming \
    --max_num_workers=10 \
    --autoscaling_algorithm=THROUGHPUT_BASED \
    --service_account_email=hrdata-sa@hrdata-gcp-project.iam.gserviceaccount.com
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io import ReadFromPubSub, WriteToBigQuery
from apache_beam.io.gcp.bigquery import BigQueryDisposition
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# =============================================================================
# Custom pipeline options (command-line args)
# =============================================================================
class HRRawIngestOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--pubsub_subscription",
            required=True,
            help="Full Pub/Sub subscription path"
        )
        parser.add_argument(
            "--bq_table",
            default="hrdata-gcp-project:hrdata.hr_raw",
            help="Target BigQuery table (project:dataset.table)"
        )
        parser.add_argument(
            "--gcs_bucket",
            default="gs://hrdata-pipeline-bucket",
            help="GCS bucket for raw backups"
        )


# =============================================================================
# Transform: Parse Pub/Sub message → hr_raw row
# =============================================================================
class ParsePubSubMessage(beam.DoFn):
    """
    Converts raw Pub/Sub message bytes into a BigQuery row dict.
    This is the equivalent of your IICS 'pass-through' mapping to TMP1.
    No transformation — store everything as-is.
    """

    def process(self, message):
        """
        message: PubsubMessage object with:
          .data              → bytes (your JSON employee payload)
          .message_id        → str (Pub/Sub message ID, like Kafka offset)
          .publish_time      → datetime (like Kafka timestamp)
          .attributes        → dict (like Kafka headers: action, emplid, etc.)
        """
        try:
            # Decode raw payload — store as-is (no parsing yet, like TMP1)
            raw_payload = message.data.decode("utf-8")

            # Validate it's valid JSON (basic check), but don't flatten
            json.loads(raw_payload)  # raises ValueError if malformed

            # Build hr_raw row — mimics your TMP1 structure
            row = {
                "message_id":         message.message_id,
                "publish_timestamp":  message.publish_time.isoformat(),
                "raw_payload":        raw_payload,
                "ingestion_timestamp": datetime.utcnow().isoformat(),
                "source_partition":   message.attributes.get("source_partition", "pubsub"),
                "source_offset":      None,  # Pub/Sub doesn't have offsets like Kafka
            }

            yield row

        except (ValueError, UnicodeDecodeError) as e:
            # Dead-letter: malformed messages go to error log
            logger.error(f"Failed to parse message {message.message_id}: {e}")
            # In production, yield to a dead-letter Pub/Sub topic here


# =============================================================================
# BigQuery schema for hr_raw (must match 02_create_bq_schemas.py)
# =============================================================================
HR_RAW_SCHEMA = {
    "fields": [
        {"name": "message_id",          "type": "STRING",    "mode": "REQUIRED"},
        {"name": "publish_timestamp",   "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "raw_payload",         "type": "STRING",    "mode": "REQUIRED"},
        {"name": "ingestion_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "source_partition",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "source_offset",       "type": "INTEGER",   "mode": "NULLABLE"},
    ]
}


# =============================================================================
# Main pipeline
# =============================================================================
def run():
    options    = HRRawIngestOptions()
    std_opts   = options.view_as(StandardOptions)
    std_opts.streaming = True  # This is a streaming pipeline (like Kafka consumer)

    custom_opts = options.view_as(HRRawIngestOptions)

    with beam.Pipeline(options=options) as pipeline:

        # ── Step 1: Read from Pub/Sub (replaces Kafka consumer in IICS) ──
        raw_messages = (
            pipeline
            | "ReadFromPubSub" >> ReadFromPubSub(
                subscription=custom_opts.pubsub_subscription,
                with_attributes=True,   # Get message ID, timestamp, attributes
                timestamp_attribute=None  # Use Pub/Sub event time
            )
        )

        # ── Step 2: Parse each message into a row dict ──
        parsed_rows = (
            raw_messages
            | "ParseMessages" >> beam.ParDo(ParsePubSubMessage())
        )

        # ── Step 3: Write to BigQuery hr_raw (append-only, no truncation) ──
        # WRITE_APPEND = always append, history preserved (same as your TMP1 design)
        parsed_rows | "WriteToBigQuery" >> WriteToBigQuery(
            table=custom_opts.bq_table,
            schema=HR_RAW_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,   # Append, never truncate
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
            # Batch inserts in windows for efficiency (3M records/day = ~34/sec)
            method=WriteToBigQuery.Method.STREAMING_INSERTS,
        )

        # ── Step 4: Also backup raw payloads to GCS (windowed file writes) ──
        # Windows messages into 5-minute batches → writes dated JSONL files
        (
            parsed_rows
            | "WindowForGCS" >> beam.WindowInto(
                beam.window.FixedWindows(300)  # 5-minute windows
            )
            | "FormatForGCS" >> beam.Map(
                lambda row: json.dumps(row)
            )
            | "WriteToGCS" >> beam.io.WriteToText(
                file_path_prefix=f"{custom_opts.gcs_bucket}/raw/hr_events",
                file_name_suffix=".jsonl",
                shard_name_template="-SSSSS-of-NNNNN"
            )
        )

    logger.info("Pipeline 1 (Raw Ingest) started successfully")


if __name__ == "__main__":
    run()

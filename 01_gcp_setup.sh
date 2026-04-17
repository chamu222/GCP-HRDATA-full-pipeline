#!/bin/bash
# =============================================================================
# 01_gcp_setup.sh
# Sets up the GCP project, enables APIs, creates service account, GCS bucket
# Run: bash setup/01_gcp_setup.sh
# =============================================================================

set -e  # Exit on any error

# ---- CONFIGURATION: Change these values ----
PROJECT_ID="project-2b3ad53d-9333-487e-a4a"       # Your GCP project ID
REGION="us-central1"                  # GCP region
ZONE="us-central1-a"
GCS_BUCKET="gs://hrdata-pipeline-bucket"
SERVICE_ACCOUNT="hrdata-sa"
BQ_DATASET="hrdata"
# --------------------------------------------

echo ">>> Step 1: Set active GCP project"
gcloud config set project $PROJECT_ID

echo ">>> Step 2: Enable required GCP APIs"
gcloud services enable \
  pubsub.googleapis.com \
  dataflow.googleapis.com \
  bigquery.googleapis.com \
  storage.googleapis.com \
  composer.googleapis.com \
  cloudresourcemanager.googleapis.com \
  iam.googleapis.com

echo ">>> Step 3: Create GCS bucket for Dataflow temp files + raw backup"
gsutil mb -p $PROJECT_ID -c STANDARD -l $REGION $GCS_BUCKET || echo "Bucket already exists"

# Create sub-folders (GCS uses virtual folders via prefixes)
gsutil cp /dev/null ${GCS_BUCKET}/raw/.keep
gsutil cp /dev/null ${GCS_BUCKET}/staging/.keep
gsutil cp /dev/null ${GCS_BUCKET}/dataflow-temp/.keep
gsutil cp /dev/null ${GCS_BUCKET}/dataflow-staging/.keep

echo ">>> Step 4: Create service account for Dataflow jobs"
gcloud iam service-accounts create $SERVICE_ACCOUNT \
  --display-name="HRDATA Pipeline Service Account" || echo "SA already exists"

SA_EMAIL="${SERVICE_ACCOUNT}@${PROJECT_ID}.iam.gserviceaccount.com"

echo ">>> Step 5: Grant required IAM roles to service account"
for ROLE in \
  roles/dataflow.worker \
  roles/bigquery.dataEditor \
  roles/bigquery.jobUser \
  roles/pubsub.subscriber \
  roles/pubsub.publisher \
  roles/storage.objectAdmin; do
    gcloud projects add-iam-policy-binding $PROJECT_ID \
      --member="serviceAccount:${SA_EMAIL}" \
      --role="$ROLE"
done

echo ">>> Step 6: Create BigQuery dataset"
bq --location=US mk --dataset ${PROJECT_ID}:${BQ_DATASET} || echo "Dataset already exists"

echo ">>> Step 7: Create service account key (for local testing)"
gcloud iam service-accounts keys create ./hrdata-sa-key.json \
  --iam-account=$SA_EMAIL

echo ""
echo "======================================================"
echo "Setup complete!"
echo "Project     : $PROJECT_ID"
echo "Bucket      : $GCS_BUCKET"
echo "BQ Dataset  : $BQ_DATASET"
echo "SA Email    : $SA_EMAIL"
echo "SA Key      : ./hrdata-sa-key.json"
echo ""
echo "Next: Set env variable:"
echo "  export GOOGLE_APPLICATION_CREDENTIALS=./hrdata-sa-key.json"
echo "======================================================"

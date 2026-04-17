
#!/bin/bash
PROJECT_ID="project-2b3ad53d-9333-487e-a4a"

echo ">>> Creating Pub/Sub topics"

gcloud pubsub topics create hr-events \
  --project=$PROJECT_ID || echo "Topic hr-events already exists"

gcloud pubsub topics create hr-metadata \
  --project=$PROJECT_ID || echo "Topic hr-metadata already exists"

echo ">>> Creating Pub/Sub subscriptions"

gcloud pubsub subscriptions create hr-events-raw-sub \
  --topic=hr-events \
  --project=$PROJECT_ID \
  --ack-deadline=600 \
  --message-retention-duration=7d || echo "Subscription already exists"

gcloud pubsub subscriptions create hr-metadata-sub \
  --topic=hr-metadata \
  --project=$PROJECT_ID \
  --ack-deadline=300 \
  --message-retention-duration=3d || echo "Subscription already exists"

echo ""
echo "======================================================"
echo "Pub/Sub setup complete!"
echo "Topics:  hr-events  |  hr-metadata"
echo "Subs:    hr-events-raw-sub  |  hr-metadata-sub"
echo "======================================================"
EOF

bash setup/03_create_pubsub.sh
# Message Post App (GCP • FastAPI • Firestore • Pub/Sub • BigQuery • Cloud Run)

A minimal social-post backend that:
- Lets logged-in Google users create posts and add comments (JWT required)
- Stores posts/comments in Firestore
- Publishes comment events to Pub/Sub
- Streams comment events to BigQuery (direct Pub/Sub subscription)
- Runs on Cloud Run; built by Cloud Build; image in Artifact Registry

## Architecture
FastAPI → Firestore
          ↘ Pub/Sub → BigQuery (direct subscription)

## Prerequisites
- gcloud CLI authenticated and project selected
- Roles (ask reviewer if missing any):
  - Artifact Registry Admin / Writer
  - Cloud Build Editor
  - Cloud Run Admin + Service Account User
  - Pub/Sub Admin
  - BigQuery Admin
  - Firestore User

## Enable services
gcloud config set project <PROJECT_ID>
gcloud services enable run.googleapis.com cloudbuild.googleapis.com firestore.googleapis.com pubsub.googleapis.com bigquery.googleapis.com artifactregistry.googleapis.com

## Firestore (Native mode)
Create the Firestore DB in the console if prompted (region near europe-west1).

## Artifact Registry
gcloud artifacts repositories create apps --repository-format=docker --location=europe-west1

## Build & push
cd api
gcloud builds submit --region=europe-west1

## Deploy to Cloud Run
# You can keep the service public (assignment testers can hit it easily)
gcloud run deploy message-api \
  --image europe-west1-docker.pkg.dev/$PROJECT_ID/apps/message-api:latest \
  --region europe-west1 \
  --allow-unauthenticated \
  --set-env-vars GOOGLE_CLOUD_PROJECT=$PROJECT_ID,PUBSUB_TOPIC=comments-stream-<yourname>

# Optionally restrict audience checking (recommended):
#   - If you have an OAuth client ID, add GOOGLE_CLIENT_ID
#   - Also set RUN_AUDIENCE to your service URL to accept gcloud tokens
# gcloud run deploy ... --set-env-vars GOOGLE_CLIENT_ID=<client-id>,RUN_AUDIENCE=<service-url>

## Pub/Sub Topic
gcloud pubsub topics create comments-stream-<yourname>

## BigQuery (Option A: Direct Pub/Sub subscription)
1) Create dataset:
   bq --location=europe-west1 mk --dataset posts_analytics
2) In BigQuery UI: Create table → Source: Pub/Sub → select topic comments-stream-<yourname>
   Destination: posts_analytics.comments_stream
   Format: JSON
   Schema: postId STRING, authorEmail STRING, commentBody STRING, createdAt TIMESTAMP

## Testing Auth (Google ID token, no Firebase)
### Option 1: gcloud (best for Cloud Run)
# Set your service URL:
SERVICE_URL="https://message-api-<PROJECT_NUMBER>.europe-west1.run.app"
TOKEN=$(gcloud auth print-identity-token --audiences="$SERVICE_URL")
# Create a post:
curl -X POST "$SERVICE_URL/posts" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"body":"Hello from Google ID token"}'

# List posts:
curl -H "Authorization: Bearer $TOKEN" "$SERVICE_URL/posts"

# Add a comment (replace POST_ID):
curl -X POST "$SERVICE_URL/posts/POST_ID/comments" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"body":"Nice post!"}'

### Option 2: Web client Google Sign-In
Obtain a web ID token and use it as Bearer; if you set GOOGLE_CLIENT_ID, the API enforces aud match.

## Verify data flow
- Firestore: posts + subcollection /posts/{id}/comments/{id}
- Pub/Sub: topic receives comment events
- BigQuery: SELECT * FROM `PROJECT_ID.posts_analytics.comments_stream` ORDER BY createdAt DESC

## Example SQL (Step 6)
-- 1) Top commenters by count (last 7 days)
SELECT authorEmail, COUNT(*) AS comments
FROM `PROJECT_ID.posts_analytics.comments_stream`
WHERE createdAt >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY authorEmail
ORDER BY comments DESC
LIMIT 10;

-- 2) Comments per post (last 7 days)
SELECT postId, COUNT(*) AS comments
FROM `PROJECT_ID.posts_analytics.comments_stream`
WHERE createdAt >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY postId
ORDER BY comments DESC;

## Screenshots to include for submission
1) Cloud Run service details (URL visible)
2) BigQuery table preview showing comment rows
3) Postman/Curl result (200 OK) with Authorization header (redacted token)

## Notes / Assumptions
- Auth uses Google ID tokens (issuer accounts.google.com), no Firebase dependency.
- Audience validation: accepts GOOGLE_CLIENT_ID and/or Cloud Run URL if provided.
- Public Cloud Run is acceptable because API still enforces JWT at app level (assignment demo).

import os
import time
import json
from datetime import datetime, timezone
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Depends, Header
from pydantic import BaseModel, Field

from google.cloud import bigquery
from google.cloud import pubsub_v1
from google.oauth2 import id_token
from google.auth.transport import requests as grequests

# -------- Config --------
PROJECT_ID = os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("PROJECT_ID")
if not PROJECT_ID:
    raise RuntimeError("Set env var GOOGLE_CLOUD_PROJECT (or PROJECT_ID).")

DATASET = os.getenv("BQ_DATASET", "posts_analytics")
POSTS_TABLE = os.getenv("BQ_POSTS_TABLE", "posts")  # dataset.table already created
PUBSUB_TOPIC = os.getenv("PUBSUB_TOPIC", "comments-stream-sample")
AUTH = os.getenv("AUTH", "0") == "1"  # set AUTH=1 to require Google identity token

LOCATION = os.getenv("BQ_LOCATION", "europe-west1")

app = FastAPI(title="Message Post App", version="1.0.0")

bq = bigquery.Client(project=PROJECT_ID)
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, PUBSUB_TOPIC)

# -------- Models --------
class AuthedUser(BaseModel):
    email: str

class PostIn(BaseModel):
    body: str = Field(min_length=1, max_length=4000)

class PostOut(PostIn):
    id: str
    user_email: str
    created_at: datetime
    updated_at: datetime
    comments_count: int = 0

class CommentIn(BaseModel):
    body: str = Field(min_length=1, max_length=4000)

class CommentOut(CommentIn):
    id: str
    postId: str
    userEmail: str
    createdAt: float

# -------- Auth --------
def get_user(authorization: Optional[str] = Header(None)) -> AuthedUser:
    """
    If AUTH=1, expect a Google Identity Token in 'Authorization: Bearer <token>'.
    We verify it and take the 'email' claim.
    If AUTH=0, allow anonymous (email='anonymous@local').
    """
    if not AUTH:
        return AuthedUser(email="anonymous@local")

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1]
    try:
        # Not passing audience -> more forgiving for this assignment/demo
        claims = id_token.verify_oauth2_token(token, grequests.Request())
        email = claims.get("email")
        if not email:
            raise ValueError("email claim missing")
        return AuthedUser(email=email)
    except Exception:
        raise HTTPException(status_code=401, detail="Invalid Google identity token")

# -------- Helpers --------
def now_ts() -> datetime:
    return datetime.now(timezone.utc)

def table_fqn(dataset: str, table: str) -> str:
    return f"{PROJECT_ID}.{dataset}.{table}"

def insert_post_row(post_id: str, email: str, body: str):
    rows = [{
        "id": post_id,
        "user_email": email,
        "body": body,
        "created_at": now_ts().isoformat(),
        "updated_at": now_ts().isoformat(),
        "comments_count": 0
    }]
    errors = bq.insert_rows_json(table_fqn(DATASET, POSTS_TABLE), rows)
    if errors:
        raise RuntimeError(f"BigQuery insert error: {errors}")

def update_post_body(post_id: str, new_body: str):
    sql = f"""
    UPDATE `{table_fqn(DATASET, POSTS_TABLE)}`
    SET body = @body, updated_at = CURRENT_TIMESTAMP()
    WHERE id = @id
    """
    job = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("body", "STRING", new_body),
                bigquery.ScalarQueryParameter("id", "STRING", post_id),
            ]
        ),
        location=LOCATION,
    )
    job.result()
    if job.num_dml_affected_rows == 0:
        raise HTTPException(404, "Post not found")

def delete_post_row(post_id: str):
    sql = f"DELETE FROM `{table_fqn(DATASET, POSTS_TABLE)}` WHERE id = @id"
    job = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("id", "STRING", post_id)]
        ),
        location=LOCATION,
    )
    job.result()
    if job.num_dml_affected_rows == 0:
        raise HTTPException(404, "Post not found")

def inc_comments_count(post_id: str):
    sql = f"""
    UPDATE `{table_fqn(DATASET, POSTS_TABLE)}`
    SET comments_count = IFNULL(comments_count, 0) + 1, updated_at = CURRENT_TIMESTAMP()
    WHERE id = @id
    """
    job = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("id", "STRING", post_id)]
        ),
        location=LOCATION,
    )
    job.result()

def fetch_post(post_id: str) -> Optional[PostOut]:
    sql = f"""
    SELECT id, user_email, body, created_at, updated_at, comments_count
    FROM `{table_fqn(DATASET, POSTS_TABLE)}`
    WHERE id = @id
    """
    rows = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("id", "STRING", post_id)]
        ),
        location=LOCATION,
    ).result()
    for r in rows:
        return PostOut(
            id=r["id"],
            user_email=r["user_email"],
            body=r["body"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
            comments_count=r["comments_count"] or 0,
        )
    return None

def list_posts_query(limit: int = 50) -> List[PostOut]:
    sql = f"""
    SELECT id, user_email, body, created_at, updated_at, comments_count
    FROM `{table_fqn(DATASET, POSTS_TABLE)}`
    ORDER BY created_at DESC
    LIMIT @limit
    """
    rows = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("limit", "INT64", limit)]
        ),
        location=LOCATION,
    ).result()
    return [
        PostOut(
            id=r["id"],
            user_email=r["user_email"],
            body=r["body"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
            comments_count=r["comments_count"] or 0,
        )
        for r in rows
    ]

def list_posts_by_email_query(email: str, limit: int = 50) -> List[PostOut]:
    sql = f"""
    SELECT id, user_email, body, created_at, updated_at, comments_count
    FROM `{table_fqn(DATASET, POSTS_TABLE)}`
    WHERE user_email = @email
    ORDER BY created_at DESC
    LIMIT @limit
    """
    rows = bq.query(
        sql,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("email", "STRING", email),
                bigquery.ScalarQueryParameter("limit", "INT64", limit),
            ]
        ),
        location=LOCATION,
    ).result()
    return [
        PostOut(
            id=r["id"],
            user_email=r["user_email"],
            body=r["body"],
            created_at=r["created_at"],
            updated_at=r["updated_at"],
            comments_count=r["comments_count"] or 0,
        )
        for r in rows
    ]

# -------- Health / Root --------
@app.get("/healthz")
@app.get("/healthz/")
def healthz():
    return {"status": "ok"}

@app.get("/")
def root():
    return {"status": "ok", "service": "message-post-api"}

# -------- CRUD: Posts (BigQuery) --------
@app.post("/posts", response_model=PostOut)
def add_post(p: PostIn, user: AuthedUser = Depends(get_user)):
    # Use a compact unique id for demo (epoch-ms)
    post_id = str(int(time.time() * 1000))
    insert_post_row(post_id, user.email, p.body)
    out = fetch_post(post_id)
    assert out is not None
    return out

@app.get("/posts", response_model=List[PostOut])
def list_posts(user: AuthedUser = Depends(get_user)):
    return list_posts_query(100)

@app.get("/posts/{post_id}", response_model=PostOut)
def get_post(post_id: str, user: AuthedUser = Depends(get_user)):
    out = fetch_post(post_id)
    if not out:
        raise HTTPException(404, "Post not found")
    return out

@app.get("/users/{email}/posts", response_model=List[PostOut])
def list_posts_by_user(email: str, user: AuthedUser = Depends(get_user)):
    return list_posts_by_email_query(email, 100)

@app.put("/posts/{post_id}", response_model=PostOut)
def update_post(post_id: str, p: PostIn, user: AuthedUser = Depends(get_user)):
    # (Simple policy) allow the same caller to update anything for the assignment
    update_post_body(post_id, p.body)
    out = fetch_post(post_id)
    if not out:
        raise HTTPException(404, "Post not found")
    return out

@app.delete("/posts/{post_id}")
def delete_post(post_id: str, user: AuthedUser = Depends(get_user)):
    delete_post_row(post_id)
    return {"status": "deleted", "id": post_id}

# -------- Comments + Pub/Sub --------
@app.post("/posts/{post_id}/comments", response_model=CommentOut)
def add_comment(post_id: str, c: CommentIn, user: AuthedUser = Depends(get_user)):
    # ensure post exists
    if not fetch_post(post_id):
        raise HTTPException(404, "Post not found")

    comment_id = str(int(time.time() * 1000))
    now = time.time()

    # Publish JSON to Pub/Sub (used by BigQuery direct subscription)
    message = json.dumps(
        {
            "postId": post_id,
            "commentId": comment_id,
            "userEmail": user.email,
            "text": c.body,
            "timestamp": now,
        }
    ).encode("utf-8")

event = {
    "id": comment_id,
    "postId": post_id,
    "userEmail": user.email,
    "body": c.body,
    "createdAt": now
}

try:
    publisher.publish(
        topic_path,
        json.dumps(event).encode("utf-8")  # ✅ required for Pub/Sub → BigQuery
    )
except Exception as e:
    print("Pub/Sub publish error:", e)


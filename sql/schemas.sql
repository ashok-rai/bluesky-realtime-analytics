CREATE TABLE IF NOT EXISTS `${project}.${dataset}.posts` (
  post_uri STRING NOT NULL OPTIONS(description="at://did/app.bsky.feed.post/rkey - primary key"),
  did STRING, rkey STRING, cid STRING,
  seq INT64 OPTIONS(description="Jetstream sequence of the latest applied event"),
  operation STRING,
  created_at TIMESTAMP OPTIONS(description="record createdAt (client clock)"),
  event_time TIMESTAMP OPTIONS(description="Jetstream commit time of first-seen event (partition key)"),
  ingested_at TIMESTAMP,
  text STRING,
  langs ARRAY<STRING>, hashtags ARRAY<STRING>, mentions ARRAY<STRING>, topics ARRAY<STRING>,
  is_reply BOOL, reply_parent_uri STRING, reply_root_uri STRING,
  is_deleted BOOL, deleted_at TIMESTAMP
)
PARTITION BY DATE(event_time)
CLUSTER BY post_uri
OPTIONS(description="One row per observed post (latest state). Deleted posts are flagged, not removed.");

CREATE TABLE IF NOT EXISTS `${project}.${dataset}.engagement_events` (
  event_key STRING NOT NULL OPTIONS(description="record_uri|operation|rev - primary key"),
  record_uri STRING,
  engagement_type STRING OPTIONS(description="like | repost | reply"),
  operation STRING OPTIONS(description="create | delete"),
  actor_did STRING,
  subject_post_uri STRING OPTIONS(description="target post; NULL for like/repost deletes"),
  seq INT64, event_time TIMESTAMP, ingested_at TIMESTAMP
)
PARTITION BY DATE(event_time)
CLUSTER BY engagement_type, subject_post_uri
OPTIONS(description="One row per observed like/repost/reply event.");

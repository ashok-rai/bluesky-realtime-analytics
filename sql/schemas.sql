CREATE TABLE IF NOT EXISTS `${project}.${dataset}.posts` (
    post_uri STRING,
    did STRING,
    rkey STRING,
    cid STRING,
    seq INT64,
    operation STRING,
    created_at TIMESTAMP,
    event_time TIMESTAMP,
    ingested_at TIMESTAMP,
    text STRING,
    langs ARRAY<STRING>,
    hashtags ARRAY<STRING>,
    mentions ARRAY<STRING>,
    topics ARRAY<STRING>,
    is_reply BOOL,
    reply_parent_uri STRING,
    reply_root_uri STRING,
    is_deleted BOOL,
    deleted_at TIMESTAMP,
    dt DATE
)
PARTITION BY DATE(event_time)
CLUSTER BY post_uri, did
OPTIONS (
    partition_expiration_days = 7,
    require_partition_filter = TRUE
);

CREATE TABLE IF NOT EXISTS `${project}.${dataset}.engagement` (
    event_key STRING,
    record_uri STRING,
    engagement_type STRING,
    operation STRING,
    actor_did STRING,
    subject_post_uri STRING,
    seq INT64,
    event_time TIMESTAMP,
    ingested_at TIMESTAMP,
    dt DATE
)
PARTITION BY DATE(event_time)
CLUSTER BY subject_post_uri, engagement_type
OPTIONS (
    partition_expiration_days = 7,
    require_partition_filter = TRUE
);
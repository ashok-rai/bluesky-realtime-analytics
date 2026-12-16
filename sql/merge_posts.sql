MERGE `${project}.${dataset}.posts` T
USING (
    SELECT *
    FROM `${project}.${dataset}.${staging}`
    WHERE event_time >= TIMESTAMP_SUB(
        CURRENT_TIMESTAMP(), INTERVAL 7 DAY
    )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY post_uri
        ORDER BY seq DESC
    ) = 1
) S
ON T.post_uri = S.post_uri
AND T.event_time >= TIMESTAMP(
    DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
)

WHEN MATCHED AND S.seq > T.seq AND S.is_deleted
THEN UPDATE SET
    is_deleted = TRUE,
    deleted_at = S.deleted_at,
    seq = S.seq,
    operation = S.operation,
    ingested_at = S.ingested_at

WHEN MATCHED AND S.seq > T.seq
THEN UPDATE SET
    cid = S.cid,
    seq = S.seq,
    operation = S.operation,
    created_at = S.created_at,
    text = S.text,
    langs = S.langs,
    hashtags = S.hashtags,
    mentions = S.mentions,
    topics = S.topics,
    is_reply = S.is_reply,
    reply_parent_uri = S.reply_parent_uri,
    reply_root_uri = S.reply_root_uri,
    ingested_at = S.ingested_at,
    is_deleted = S.is_deleted,
    deleted_at = S.deleted_at

WHEN NOT MATCHED THEN INSERT (
    post_uri, did, rkey, cid, seq, operation,
    created_at, event_time, ingested_at, text,
    langs, hashtags, mentions, topics,
    is_reply, reply_parent_uri, reply_root_uri,
    is_deleted, deleted_at, dt
)
VALUES (
    S.post_uri, S.did, S.rkey, S.cid,
    S.seq, S.operation, S.created_at,
    S.event_time, S.ingested_at, S.text,
    S.langs, S.hashtags, S.mentions, S.topics,
    S.is_reply, S.reply_parent_uri,
    S.reply_root_uri, S.is_deleted,
    S.deleted_at, DATE(S.event_time)
);
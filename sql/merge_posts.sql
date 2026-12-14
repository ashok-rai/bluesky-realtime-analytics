MERGE `${project}.${dataset}.posts` T
USING (
  SELECT * FROM `${project}.${dataset}.${staging}`
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY post_uri ORDER BY seq DESC) = 1
) S
ON T.post_uri = S.post_uri
WHEN MATCHED AND S.seq > T.seq AND S.is_deleted THEN UPDATE SET
  is_deleted = TRUE, deleted_at = S.deleted_at, seq = S.seq,
  operation = S.operation, ingested_at = S.ingested_at
WHEN MATCHED AND S.seq > T.seq THEN UPDATE SET
  cid = S.cid, seq = S.seq, operation = S.operation, created_at = S.created_at,
  text = S.text, langs = S.langs, hashtags = S.hashtags, mentions = S.mentions,
  topics = S.topics, is_reply = S.is_reply, reply_parent_uri = S.reply_parent_uri,
  reply_root_uri = S.reply_root_uri, ingested_at = S.ingested_at
WHEN NOT MATCHED THEN INSERT ROW

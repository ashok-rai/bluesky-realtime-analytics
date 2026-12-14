CREATE OR REPLACE VIEW `${project}.${dataset}.v_posts_current`
OPTIONS(description="Observed posts excluding deleted ones.") AS
SELECT * FROM `${project}.${dataset}.posts` WHERE NOT is_deleted;

CREATE OR REPLACE VIEW `${project}.${dataset}.v_engagement_net`
OPTIONS(description="Likes/reposts/replies still standing: creates without a later delete; replies whose post was deleted are excluded.") AS
SELECT e.* FROM `${project}.${dataset}.engagement_events` e
WHERE e.operation = 'create'
  AND NOT EXISTS (
    SELECT 1 FROM `${project}.${dataset}.engagement_events` d
    WHERE d.operation = 'delete' AND d.record_uri = e.record_uri AND d.seq > e.seq)
  AND NOT (e.engagement_type = 'reply' AND EXISTS (
    SELECT 1 FROM `${project}.${dataset}.posts` p
    WHERE p.post_uri = e.record_uri AND p.is_deleted));

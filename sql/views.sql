CREATE OR REPLACE VIEW
`${project}.${dataset}.v_posts_current` AS

SELECT *
FROM `${project}.${dataset}.posts`
WHERE NOT is_deleted
AND event_time >= TIMESTAMP_SUB(
    CURRENT_TIMESTAMP(), INTERVAL 7 DAY
);


CREATE OR REPLACE VIEW
`${project}.${dataset}.v_engagement_net` AS

SELECT e.*
FROM `${project}.${dataset}.engagement` e
WHERE e.operation = 'create'
AND e.event_time >= TIMESTAMP_SUB(
    CURRENT_TIMESTAMP(), INTERVAL 7 DAY
)
AND NOT EXISTS (
    SELECT 1
    FROM `${project}.${dataset}.engagement` d
    WHERE d.operation = 'delete'
    AND d.record_uri = e.record_uri
    AND d.seq > e.seq
    AND d.event_time >= TIMESTAMP_SUB(
        CURRENT_TIMESTAMP(), INTERVAL 7 DAY
    )
)
AND NOT (
    e.engagement_type = 'reply'
    AND EXISTS (
        SELECT 1
        FROM `${project}.${dataset}.posts` p
        WHERE p.post_uri = e.record_uri
        AND p.is_deleted
        AND p.event_time >= TIMESTAMP_SUB(
            CURRENT_TIMESTAMP(), INTERVAL 7 DAY
        )
    )
);
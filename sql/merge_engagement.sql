MERGE `${project}.${dataset}.engagement` T
USING (
    SELECT *
    FROM `${project}.${dataset}.${staging}`
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY event_key
        ORDER BY seq DESC
    ) = 1
) S
ON T.event_key = S.event_key
AND T.event_time BETWEEN
    TIMESTAMP('${lo}') AND TIMESTAMP('${hi}')

WHEN NOT MATCHED THEN INSERT (
    event_key, record_uri, engagement_type,
    operation, actor_did, subject_post_uri,
    seq, event_time, ingested_at, dt
)
VALUES (
    S.event_key, S.record_uri, S.engagement_type,
    S.operation, S.actor_did, S.subject_post_uri,
    S.seq, S.event_time, S.ingested_at,
    DATE(S.event_time)
);
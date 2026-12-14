MERGE `${project}.${dataset}.engagement_events` T
USING (
  SELECT * FROM `${project}.${dataset}.${staging}`
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_key ORDER BY seq DESC) = 1
) S
ON T.event_key = S.event_key
   AND T.event_time BETWEEN TIMESTAMP('${lo}') AND TIMESTAMP('${hi}')
WHEN NOT MATCHED THEN INSERT ROW

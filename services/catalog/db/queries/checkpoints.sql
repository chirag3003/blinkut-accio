-- name: LoadCheckpoint :one
SELECT last_processed_offset
FROM catalog.consumer_checkpoints
WHERE consumer_name = $1 AND stream_name = $2;

-- name: AdvanceCheckpoint :exec
INSERT INTO catalog.consumer_checkpoints AS c (consumer_name, stream_name, last_processed_offset)
VALUES ($1, $2, $3)
ON CONFLICT (consumer_name, stream_name) DO UPDATE
SET last_processed_offset = EXCLUDED.last_processed_offset,
    updated_at = now()
WHERE c.last_processed_offset < EXCLUDED.last_processed_offset;

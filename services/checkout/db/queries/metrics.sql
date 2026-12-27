-- name: SagaAge :one
SELECT extract(epoch FROM clock_timestamp() - created_at)::float8
FROM checkout.sagas
WHERE payment_attempt_id = $1;

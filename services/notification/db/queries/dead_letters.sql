-- name: InsertDeadLetterEvent :exec
INSERT INTO notification.dead_letter_events (
    id, event_id, event_type, consumer_name, stream_name, stream_offset,
    raw_payload, error_reason
) VALUES (
    @id, @event_id, @event_type, @consumer_name, @stream_name, @stream_offset,
    @raw_payload, @error_reason
);

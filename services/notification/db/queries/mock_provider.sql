-- name: GetMockDelivery :one
SELECT notification_id, user_id, channel, notification_type, message, provider_message_id, delivered_at
FROM notification.mock_deliveries
WHERE notification_id = @notification_id;

-- name: InsertMockDelivery :one
INSERT INTO notification.mock_deliveries (
    notification_id, user_id, channel, notification_type, message, provider_message_id
) VALUES (
    @notification_id, @user_id, @channel, @notification_type, @message, @provider_message_id
)
ON CONFLICT (notification_id) DO NOTHING
RETURNING provider_message_id, delivered_at;

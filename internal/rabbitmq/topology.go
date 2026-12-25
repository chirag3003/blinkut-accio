package rabbitmq

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	InventoryExchange = "inventory.events"
	InventoryStream   = "inventory.stream"
	CatalogExchange   = "catalog.events"
	CatalogStream     = "catalog.stream"
	CheckoutExchange  = "checkout.events"
	CheckoutStream    = "checkout.stream"
	NotificationQueue = "notification.queue"
)

const streamMaxAge = "7D"

var streams = []struct {
	exchange, name string
	maxBytes       int64
}{
	{InventoryExchange, InventoryStream, 5 << 30},
	{CatalogExchange, CatalogStream, 1 << 30},
	{CheckoutExchange, CheckoutStream, 3 << 30},
}

var bindings = []struct{ exchange, key, queue string }{
	{InventoryExchange, "#", InventoryStream},
	{CatalogExchange, "#", CatalogStream},
	{CheckoutExchange, "#", CheckoutStream},
	{CheckoutExchange, "order.confirmed", NotificationQueue},
	{CheckoutExchange, "payment.failed", NotificationQueue},
	{CheckoutExchange, "order.expired", NotificationQueue},
	{CheckoutExchange, "order.cancelled", NotificationQueue},
	{CheckoutExchange, "refund.initiated", NotificationQueue},
	{CheckoutExchange, "refund.completed", NotificationQueue},
}

// Declare creates whatever is missing of the topology in docs/flows/06 and
// leaves the rest as it is.
func Declare(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	for _, s := range streams {
		if err := ch.ExchangeDeclare(s.exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", s.exchange, err)
		}
		if _, err := ch.QueueDeclare(s.name, true, false, false, false, amqp.Table{
			"x-queue-type":       "stream",
			"x-max-age":          streamMaxAge,
			"x-max-length-bytes": s.maxBytes,
		}); err != nil {
			return fmt.Errorf("declare stream %s: %w", s.name, err)
		}
	}
	if _, err := ch.QueueDeclare(NotificationQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare %s: %w", NotificationQueue, err)
	}
	for _, b := range bindings {
		if err := ch.QueueBind(b.queue, b.key, b.exchange, false, nil); err != nil {
			return fmt.Errorf("bind %s to %s %s: %w", b.queue, b.exchange, b.key, err)
		}
	}
	return nil
}

// RequireBindings makes sure that events published next on ch reach every queue
// that needs them. Mandatory publishing reports only an event with no route at
// all, not one missing route of several, and AMQP cannot list bindings. So this
// binds them again, which changes nothing for those that exist. It does not wait
// for a reply: the broker handles a channel's commands in order, and closes the
// channel without accepting the events if a bind fails.
func RequireBindings(ch *amqp.Channel, exchange string) error {
	for _, b := range bindings {
		if b.exchange != exchange {
			continue
		}
		if err := ch.QueueBind(b.queue, b.key, b.exchange, true, nil); err != nil {
			return fmt.Errorf("bind %s to %s %s: %w", b.queue, b.exchange, b.key, err)
		}
	}
	return nil
}

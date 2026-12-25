package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"blinkut/internal/events"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

const checkoutStream = "checkout.stream"

func isOrder(env events.Envelope, orderID string) bool {
	var id string
	return env.AggregateType == "order" && json.Unmarshal(env.AggregateID, &id) == nil && id == orderID
}

func OrderVersion(orderID string, version int64) func(events.Envelope) bool {
	return func(env events.Envelope) bool {
		return env.AggregateVersion == version && isOrder(env, orderID)
	}
}

func OfOrder(all []events.Envelope, orderID string) []events.Envelope {
	var out []events.Envelope
	for _, env := range all {
		if isOrder(env, orderID) {
			out = append(out, env)
		}
	}
	return out
}

type notificationDeliveryRow struct {
	ID               string
	EventID          string
	UserID           string
	Channel          string
	OrderID          string
	NotificationType string
	Status           string
	AttemptCount     int
	LastError        string
	DeliveredAtValid bool
}

type mockDeliveryRow struct {
	NotificationID    string
	UserID            string
	Channel           string
	NotificationType  string
	Message           string
	ProviderMessageID string
	DeliveredAt       time.Time
}

func orderNotificationDeliveries(t *testing.T, pool *pgxpool.Pool, orderID string) []notificationDeliveryRow {
	t.Helper()
	rows, err := pool.Query(t.Context(), `
		SELECT id::text, event_id::text, user_id::text, channel, order_id::text,
		       notification_type, status, attempt_count, COALESCE(last_error, ''),
		       delivered_at IS NOT NULL
		FROM notification.deliveries
		WHERE order_id = $1::uuid
		ORDER BY created_at, id`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []notificationDeliveryRow
	for rows.Next() {
		var r notificationDeliveryRow
		if err := rows.Scan(&r.ID, &r.EventID, &r.UserID, &r.Channel, &r.OrderID,
			&r.NotificationType, &r.Status, &r.AttemptCount, &r.LastError, &r.DeliveredAtValid); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func mockDeliveriesForOrder(t *testing.T, pool *pgxpool.Pool, orderID string) []mockDeliveryRow {
	t.Helper()
	rows, err := pool.Query(t.Context(), `
		SELECT m.notification_id::text, m.user_id::text, m.channel, m.notification_type,
		       m.message, m.provider_message_id::text, m.delivered_at
		FROM notification.mock_deliveries m
		JOIN notification.deliveries d ON d.id = m.notification_id
		WHERE d.order_id = $1::uuid
		ORDER BY m.delivered_at`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []mockDeliveryRow
	for rows.Next() {
		var r mockDeliveryRow
		if err := rows.Scan(&r.NotificationID, &r.UserID, &r.Channel, &r.NotificationType,
			&r.Message, &r.ProviderMessageID, &r.DeliveredAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func publishNotificationEvent(t *testing.T, s *Stack, routingKey string, body []byte) {
	t.Helper()
	WithBroker(t, s, func(ch *amqp.Channel) error {
		return ch.Publish("checkout.events", routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		})
	})
}

func makeConfirmedEvent(t *testing.T, orderID, userID uuid.UUID, productName string, qty, unitPrice int64, corrID string) ([]byte, events.Envelope) {
	t.Helper()
	attemptID := uuid.New()
	env, err := events.NewOrderConfirmed(2, events.OrderEventData{
		OrderID:          orderID,
		UserID:           userID,
		ReservationID:    uuid.New(),
		StoreID:          "s1",
		ProductID:        "milk",
		ProductName:      productName,
		Qty:              qty,
		UnitPrice:        unitPrice,
		Amount:           qty * unitPrice,
		Currency:         "INR",
		PaymentAttemptID: &attemptID,
	}, corrID, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return raw, env
}

// holdDeliveryStatus blocks UPDATEs to notification.deliveries setting NEW.status = status.
type deliveryGate struct{ conn *pgxpool.Conn }

func holdDeliveryStatus(t *testing.T, pool *pgxpool.Pool, lockID int64, status string) *deliveryGate {
	t.Helper()
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Conn().Close(context.Background())
		conn.Release()
	})
	fnName := fmt.Sprintf("notification.hold_delivery_%d", lockID)
	trigName := fmt.Sprintf("hold_delivery_%d", lockID)
	sql := fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN PERFORM pg_advisory_xact_lock_shared(%d); RETURN NEW; END $$;
		DROP TRIGGER IF EXISTS %s ON notification.deliveries;
		CREATE TRIGGER %s BEFORE UPDATE ON notification.deliveries
			FOR EACH ROW WHEN (NEW.status = '%s') EXECUTE FUNCTION %s();
		SELECT pg_advisory_lock(%d)`, fnName, lockID, trigName, trigName, status, fnName, lockID)
	if _, err := conn.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
	return &deliveryGate{conn: conn}
}

func (g *deliveryGate) waiting(t *testing.T, lockID int64) (n int) {
	t.Helper()
	if err := g.conn.QueryRow(t.Context(), `
		SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND objid = $1 AND NOT granted`, lockID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (g *deliveryGate) open(t *testing.T, lockID int64) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `SELECT pg_advisory_unlock($1)`, lockID); err != nil {
		t.Fatal(err)
	}
}

func (g *deliveryGate) drop(t *testing.T, lockID int64) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), fmt.Sprintf(`DROP TRIGGER IF EXISTS hold_delivery_%d ON notification.deliveries`, lockID)); err != nil {
		t.Fatal(err)
	}
}

func (g *deliveryGate) terminateWaiters(t *testing.T, lockID int64) {
	t.Helper()
	if _, err := g.conn.Exec(t.Context(), `
		SELECT pg_terminate_backend(pid) FROM pg_locks
		WHERE locktype = 'advisory' AND objid = $1 AND NOT granted`, lockID); err != nil {
		t.Fatal(err)
	}
	Eventually(t, 5*time.Second, func() bool { return g.waiting(t, lockID) == 0 })
}

// ackDropProxy forwards AMQP traffic until stall is called; once stalled, any
// client->server frames (such as AMQP ACKs) are discarded and drop closes the
// upstream RabbitMQ connections immediately without forwarding buffered bytes.
type ackDropProxy struct {
	URL     string
	mu      sync.Mutex
	stalled bool
	servers []net.Conn
}

func newAckDropProxy(t *testing.T, s *Stack) *ackDropProxy {
	t.Helper()
	broker, err := url.Parse(s.RabbitMQURL)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	upstream := broker.Host
	broker.Host = ln.Addr().String()
	p := &ackDropProxy{URL: broker.String()}
	t.Cleanup(func() {
		ln.Close()
		p.drop()
	})
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", upstream)
			if err != nil {
				client.Close()
				continue
			}
			p.mu.Lock()
			p.servers = append(p.servers, server)
			p.mu.Unlock()
			go func() {
				defer client.Close()
				io.Copy(client, server)
			}()
			go func() {
				defer server.Close()
				buf := make([]byte, 32<<10)
				for {
					n, err := client.Read(buf)
					if n > 0 {
						p.mu.Lock()
						stalled := p.stalled
						p.mu.Unlock()
						if !stalled {
							if _, wErr := server.Write(buf[:n]); wErr != nil {
								return
							}
						}
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	return p
}

func (p *ackDropProxy) stall() {
	p.mu.Lock()
	p.stalled = true
	p.mu.Unlock()
}

func (p *ackDropProxy) drop() {
	p.mu.Lock()
	conns := p.servers
	p.servers = nil
	p.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
}

func TestCheckoutEventProducer(t *testing.T) {
	s := NewStack(t)
	cs := StartCheckout(t, s, 1,
		"MOCK_PAYMENT_PROFILE=success",
		"MOCK_PAYMENT_MIN_DELAY=20ms",
		"MOCK_PAYMENT_MAX_DELAY=20ms",
	)
	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "milk", 5, 1)[0]
	res := Reserve(t, gw, u.Token, "", reserveBody("s1", "milk", 2), 200, "")
	order := Checkout(t, gw, u.Token, "order-pub-1", checkoutBody(res.ReservationID), 200, "")
	expectConfirmed(t, cs, u, order.ID, "milk")

	// Checkout publishes OrderCreated (v1) and OrderConfirmed (v2) in order to checkout.stream.
	got := OfOrder(ReadStream(t, s, checkoutStream, 10*time.Second, OrderVersion(order.ID, 2)), order.ID)
	want := OrderEvents(t, cs.Pool, order.ID)
	if len(got) != 2 || len(want) != 2 {
		t.Fatalf("want 2 events on stream and outbox, got %d and %d", len(got), len(want))
	}
	if got[0].EventType != "OrderCreated" || got[1].EventType != "OrderConfirmed" {
		t.Fatalf("unexpected event types: %s, %s", got[0].EventType, got[1].EventType)
	}
	for i := range got {
		if got[i].EventID != want[i].EventID || got[i].AggregateVersion != int64(i+1) {
			t.Fatalf("event %d mismatch: stream=%+v outbox=%+v", i, got[i], want[i])
		}
	}

	// Only OrderConfirmed reaches notification.queue; OrderCreated does not.
	WithBroker(t, s, func(ch *amqp.Channel) error {
		d, ok, err := ch.Get("notification.queue", true)
		if err != nil {
			return err
		}
		if !ok {
			t.Fatal("expected OrderConfirmed in notification.queue, got empty queue")
		}
		if d.MessageId != want[1].EventID.String() || d.Type != "OrderConfirmed" {
			t.Fatalf("unexpected notification.queue message: id=%s type=%s", d.MessageId, d.Type)
		}
		if extra, ok, err := ch.Get("notification.queue", true); err != nil {
			return err
		} else if ok {
			t.Fatalf("unexpected extra message in notification.queue: id=%s type=%s", extra.MessageId, extra.Type)
		}
		return nil
	})

	// Replaying checkout.stream from offset "first" never triggers notifications.
	replayed := OfOrder(ReadStream(t, s, checkoutStream, 10*time.Second, OrderVersion(order.ID, 2)), order.ID)
	if len(replayed) != 2 {
		t.Fatalf("expected 2 replayed events, got %d", len(replayed))
	}
	WithBroker(t, s, func(ch *amqp.Channel) error {
		if extra, ok, err := ch.Get("notification.queue", true); err != nil {
			return err
		} else if ok {
			t.Fatalf("stream replay triggered notification.queue delivery: id=%s type=%s", extra.MessageId, extra.Type)
		}
		return nil
	})
}

func TestNotificationOrderConfirmed(t *testing.T) {
	s := NewStack(t)

	var otlpMu sync.Mutex
	otlpPayloads := map[string][]byte{}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		otlpMu.Lock()
		otlpPayloads[r.URL.Path] = append(otlpPayloads[r.URL.Path], b...)
		otlpMu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	t.Cleanup(collector.Close)

	cs := StartCheckout(t, s, 1,
		"MOCK_PAYMENT_PROFILE=success",
		"MOCK_PAYMENT_MIN_DELAY=20ms",
		"MOCK_PAYMENT_MAX_DELAY=20ms",
	)
	notif := s.Start(t, "notification",
		"NOTIFICATION_WORKER_INTERVAL=50ms",
		"MOCK_NOTIFICATION_MIN_DELAY=5ms",
		"MOCK_NOTIFICATION_MAX_DELAY=10ms",
		"OTEL_EXPORTER_OTLP_ENDPOINT="+collector.URL,
	)

	gw := cs.Gateways[0].URL
	u := EvalSetup(t, gw, "s1", "milk", 5, 1)[0]
	res := Reserve(t, gw, u.Token, "", reserveBody("s1", "milk", 2), 200, "")
	order := Checkout(t, gw, u.Token, "notif-order-1", checkoutBody(res.ReservationID), 200, "")
	expectConfirmed(t, cs, u, order.ID, "milk")

	// Customer receives one mock notification with product name, quantity, and total.
	Eventually(t, 10*time.Second, func() bool {
		jobs := orderNotificationDeliveries(t, cs.Pool, order.ID)
		return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
	})
	jobs := orderNotificationDeliveries(t, cs.Pool, order.ID)
	if len(jobs) != 1 || jobs[0].NotificationType != "OrderConfirmed" || jobs[0].UserID != u.ID ||
		jobs[0].AttemptCount != 1 || !jobs[0].DeliveredAtValid {
		t.Fatalf("unexpected delivery job: %+v", jobs)
	}
	sent := mockDeliveriesForOrder(t, cs.Pool, order.ID)
	if len(sent) != 1 {
		t.Fatalf("want 1 mock delivery, got %d", len(sent))
	}
	// EvalSetup creates product "Evaluation Product" at default price 10000 paise -> qty 2 => INR 200.00.
	for _, want := range []string{"Evaluation Product", "2", "INR 200.00", order.ID} {
		if !strings.Contains(sent[0].Message, want) {
			t.Fatalf("mock notification message %q missing %q", sent[0].Message, want)
		}
	}

	// Republishing the exact same OrderConfirmed event creates no second job or delivery.
	orderEvents := OrderEvents(t, cs.Pool, order.ID)
	rawConfirmed, err := json.Marshal(orderEvents[1])
	if err != nil {
		t.Fatal(err)
	}
	publishNotificationEvent(t, s, "order.confirmed", rawConfirmed)
	Eventually(t, 5*time.Second, func() bool {
		return bytes.Contains(notif.Logs(t), []byte(`"result":"duplicate"`))
	})
	if gotJobs := orderNotificationDeliveries(t, cs.Pool, order.ID); len(gotJobs) != 1 {
		t.Fatalf("duplicate event created %d jobs, want 1", len(gotJobs))
	}
	if gotSent := mockDeliveriesForOrder(t, cs.Pool, order.ID); len(gotSent) != 1 {
		t.Fatalf("duplicate event created %d mock deliveries, want 1", len(gotSent))
	}

	// Malformed messages are quarantined with exact raw bytes; consumer continues processing valid events.
	rawInvalid := []byte{0xff, 0x00, '{', 'b', 'a', 'd'}
	badSchema := []byte(`{"event_id":"11111111-1111-4111-8111-111111111111","event_type":"OrderConfirmed","schema_version":99}`)
	publishNotificationEvent(t, s, "order.confirmed", rawInvalid)
	publishNotificationEvent(t, s, "order.confirmed", badSchema)

	// Publish a valid event after the malformed ones while all other services are stopped
	// to prove both consumer continuity and zero calls to other services.
	cs.Gateways[0].Stop(t)
	cs.Checkouts[0].Stop(t)
	cs.Inventory.Stop(t)
	cs.Catalog.Stop(t)

	standaloneOrderID := uuid.New()
	standaloneUserID := uuid.New()
	rawStandalone, _ := makeConfirmedEvent(t, standaloneOrderID, standaloneUserID, "Paneer", 3, 4500, "corr-standalone-1")
	publishNotificationEvent(t, s, "order.confirmed", rawStandalone)

	Eventually(t, 10*time.Second, func() bool {
		jobs := orderNotificationDeliveries(t, cs.Pool, standaloneOrderID.String())
		return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
	})
	standaloneSent := mockDeliveriesForOrder(t, cs.Pool, standaloneOrderID.String())
	if len(standaloneSent) != 1 || !strings.Contains(standaloneSent[0].Message, "Paneer") ||
		!strings.Contains(standaloneSent[0].Message, "3") || !strings.Contains(standaloneSent[0].Message, "INR 135.00") {
		t.Fatalf("unexpected standalone notification: %+v", standaloneSent)
	}

	// Check dead-letter quarantine rows have exact raw bytes and no stream offset.
	Eventually(t, 5*time.Second, func() bool {
		var count int
		if err := cs.Pool.QueryRow(t.Context(), `SELECT count(*) FROM notification.dead_letter_events`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count == 2
	})
	dlRows, err := cs.Pool.Query(t.Context(), `
		SELECT raw_payload, consumer_name, stream_name IS NULL, stream_offset IS NULL, status, error_reason
		FROM notification.dead_letter_events
		ORDER BY created_at, id`)
	if err != nil {
		t.Fatal(err)
	}
	defer dlRows.Close()
	var gotPayloads [][]byte
	for dlRows.Next() {
		var raw []byte
		var consumer, status, reason string
		var noStream, noOffset bool
		if err := dlRows.Scan(&raw, &consumer, &noStream, &noOffset, &status, &reason); err != nil {
			t.Fatal(err)
		}
		if consumer != "notification" || !noStream || !noOffset || status != "QUARANTINED" || reason == "" {
			t.Fatalf("unexpected dead letter metadata: consumer=%q noStream=%v noOffset=%v status=%q reason=%q",
				consumer, noStream, noOffset, status, reason)
		}
		gotPayloads = append(gotPayloads, raw)
	}
	if len(gotPayloads) != 2 || !bytes.Equal(gotPayloads[0], rawInvalid) || !bytes.Equal(gotPayloads[1], badSchema) {
		t.Fatalf("dead-letter raw payloads mismatch: got %q and %q", gotPayloads[0], gotPayloads[1])
	}

	// Stop notification cleanly so OTel traces and metrics flush to the collector.
	notif.Stop(t)
	logs := notif.Logs(t)
	if !bytes.Contains(logs, []byte(`"correlation_id":"corr-standalone-1"`)) ||
		!bytes.Contains(logs, []byte(`"notification delivered"`)) {
		t.Fatalf("expected correlated delivery logs, got: %s", logs)
	}
	otlpMu.Lock()
	defer otlpMu.Unlock()
	for _, wantMetric := range []string{"notification.ingested", "notification.deliveries", "notification.delivery.duration"} {
		if !bytes.Contains(otlpPayloads["/v1/metrics"], []byte(wantMetric)) {
			t.Errorf("missing exported metric %q", wantMetric)
		}
	}
	for _, wantSpan := range []string{"notification.ingest", "notification.deliver"} {
		if !bytes.Contains(otlpPayloads["/v1/traces"], []byte(wantSpan)) {
			t.Errorf("missing exported span %q", wantSpan)
		}
	}
}

func TestNotificationBrokerOutage(t *testing.T) {
	s := NewStack(t)
	cs := StartCheckout(t, s, 1,
		"MOCK_PAYMENT_PROFILE=success",
		"MOCK_PAYMENT_MIN_DELAY=20ms",
		"MOCK_PAYMENT_MAX_DELAY=20ms",
	)
	s.Start(t, "notification",
		"NOTIFICATION_WORKER_INTERVAL=50ms",
		"MOCK_NOTIFICATION_MIN_DELAY=5ms",
		"MOCK_NOTIFICATION_MAX_DELAY=5ms",
	)
	gw := cs.Gateways[0].URL

	// Warm up topology first so RabbitMQ streams are persisted cleanly before stopping broker.
	warmUser := EvalSetup(t, gw, "s1", "warm", 5, 1)[0]
	warmRes := Reserve(t, gw, warmUser.Token, "", reserveBody("s1", "warm", 2), 200, "")
	warmOrder := Checkout(t, gw, warmUser.Token, "warm-1", checkoutBody(warmRes.ReservationID), 200, "")
	expectConfirmed(t, cs, warmUser, warmOrder.ID, "warm")
	Eventually(t, 10*time.Second, func() bool {
		jobs := orderNotificationDeliveries(t, cs.Pool, warmOrder.ID)
		return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
	})

	// Stop RabbitMQ completely. Order confirmation must still succeed without waiting for the broker.
	s.docker(t, "stop", "rabbitmq")
	u := EvalSetup(t, gw, "s1", "butter", 5, 1)[0]
	res := Reserve(t, gw, u.Token, "", reserveBody("s1", "butter", 3), 200, "")
	order := Checkout(t, gw, u.Token, "outage-order-1", checkoutBody(res.ReservationID), 200, "")
	Eventually(t, 10*time.Second, func() bool {
		return GetOrder(t, gw, u.Token, order.ID, 200, "").OrderStatus == "CONFIRMED"
	})

	// Restart RabbitMQ. Relay publishes the committed outbox row and Notification delivers it.
	s.RestartDependency(t, "rabbitmq")
	Eventually(t, 20*time.Second, func() bool {
		jobs := orderNotificationDeliveries(t, cs.Pool, order.ID)
		return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
	})
	sent := mockDeliveriesForOrder(t, cs.Pool, order.ID)
	if len(sent) != 1 || !strings.Contains(sent[0].Message, "Evaluation Product") ||
		!strings.Contains(sent[0].Message, "3") || !strings.Contains(sent[0].Message, "INR 300.00") {
		t.Fatalf("unexpected notification after broker recovery: %+v", sent)
	}
}

func TestNotificationDeliveryResilience(t *testing.T) {
	s := NewStack(t)
	pool := openPool(t, s.DatabaseURL)

	// Declare RabbitMQ topology via a quick client start/stop or direct notification start.
	t.Run("retries transient failures with backoff and dead-letters after 8 exhausted attempts", func(t *testing.T) {
		notif := s.Start(t, "notification",
			"NOTIFICATION_WORKER_INTERVAL=25ms",
			"NOTIFICATION_RETRY_BASE=30ms",
			"NOTIFICATION_RETRY_CAP=80ms",
			"NOTIFICATION_MAX_ATTEMPTS=8",
			"MOCK_NOTIFICATION_MIN_DELAY=1ms",
			"MOCK_NOTIFICATION_MAX_DELAY=1ms",
			"MOCK_NOTIFICATION_FAIL_FIRST=2",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"notification consumer active"`))
		})

		// Order 1 fails twice transiently, succeeds on attempt 3.
		order1 := uuid.New()
		raw1, _ := makeConfirmedEvent(t, order1, uuid.New(), "Curd", 1, 5000, "corr-retry-1")
		publishNotificationEvent(t, s, "order.confirmed", raw1)

		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, order1.String())
			return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
		})
		jobs1 := orderNotificationDeliveries(t, pool, order1.String())
		if jobs1[0].AttemptCount != 3 {
			t.Fatalf("want 3 attempts (2 transient failures + 1 success), got %d", jobs1[0].AttemptCount)
		}
		if sent := mockDeliveriesForOrder(t, pool, order1.String()); len(sent) != 1 {
			t.Fatalf("want 1 mock delivery, got %d", len(sent))
		}

		// Restart in transient_failure mode: exhausts all 8 attempts and becomes DEAD_LETTER.
		notif.Restart(t,
			"MOCK_NOTIFICATION_FAIL_FIRST=0",
			"MOCK_NOTIFICATION_MODE=transient_failure",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"notification consumer active"`))
		})
		order2 := uuid.New()
		raw2, _ := makeConfirmedEvent(t, order2, uuid.New(), "Bread", 2, 4000, "corr-exhaust-1")
		publishNotificationEvent(t, s, "order.confirmed", raw2)

		Eventually(t, 15*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, order2.String())
			return len(jobs) == 1 && jobs[0].Status == "DEAD_LETTER"
		})
		jobs2 := orderNotificationDeliveries(t, pool, order2.String())
		if jobs2[0].AttemptCount != 8 || jobs2[0].LastError == "" {
			t.Fatalf("want exhausted dead letter with 8 attempts, got %+v", jobs2[0])
		}
		if sent := mockDeliveriesForOrder(t, pool, order2.String()); len(sent) != 0 {
			t.Fatalf("exhausted job should have 0 mock deliveries, got %d", len(sent))
		}

		// Restart in timeout mode with short timeout and 2 attempts -> times out and dead-letters.
		notif.Restart(t,
			"MOCK_NOTIFICATION_MODE=timeout",
			"NOTIFICATION_DELIVERY_TIMEOUT=100ms",
			"NOTIFICATION_MAX_ATTEMPTS=2",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"notification consumer active"`))
		})
		order3 := uuid.New()
		raw3, _ := makeConfirmedEvent(t, order3, uuid.New(), "Eggs", 6, 1000, "corr-timeout-1")
		publishNotificationEvent(t, s, "order.confirmed", raw3)

		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, order3.String())
			return len(jobs) == 1 && jobs[0].Status == "DEAD_LETTER"
		})
		jobs3 := orderNotificationDeliveries(t, pool, order3.String())
		if jobs3[0].AttemptCount != 2 || !strings.Contains(jobs3[0].LastError, "deadline") {
			t.Fatalf("want timeout dead letter after 2 attempts, got %+v", jobs3[0])
		}
		notif.Stop(t)
	})

	t.Run("killing worker before AMQP ack still yields one job and one delivery", func(t *testing.T) {
		proxy := newAckDropProxy(t, s)
		notif := s.Start(t, "notification",
			"RABBITMQ_URL="+proxy.URL,
			"NOTIFICATION_WORKER_INTERVAL=1h", // Pause delivery worker during ingestion crash.
			"MOCK_NOTIFICATION_MIN_DELAY=1ms",
			"MOCK_NOTIFICATION_MAX_DELAY=1ms",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"notification consumer active"`))
		})

		// Drop client->broker frames so AMQP ACK never reaches RabbitMQ after DB commit.
		proxy.stall()
		orderID := uuid.New()
		raw, _ := makeConfirmedEvent(t, orderID, uuid.New(), "Mango", 2, 7500, "corr-kill-ack")
		publishNotificationEvent(t, s, "order.confirmed", raw)

		// Job is durably committed in PostgreSQL while ACK is discarded before RabbitMQ.
		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, orderID.String())
			return len(jobs) == 1 && jobs[0].Status == "PENDING"
		})
		// Kill worker and drop the upstream broker socket so RabbitMQ requeues the unacked delivery.
		notif.Kill(t)
		proxy.drop()

		// Restart against RabbitMQ directly: RabbitMQ redelivers the unacked message,
		// consumer deduplicates the job, and delivery worker sends once.
		notif.Restart(t,
			"RABBITMQ_URL="+s.RabbitMQURL,
			"NOTIFICATION_WORKER_INTERVAL=25ms",
		)
		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, orderID.String())
			return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
		})
		Eventually(t, 5*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"result":"duplicate"`))
		})
		if jobs := orderNotificationDeliveries(t, pool, orderID.String()); len(jobs) != 1 {
			t.Fatalf("want 1 job after redelivery, got %d", len(jobs))
		}
		if sent := mockDeliveriesForOrder(t, pool, orderID.String()); len(sent) != 1 {
			t.Fatalf("want 1 mock delivery after redelivery, got %d", len(sent))
		}
		notif.Stop(t)
	})

	t.Run("killing worker after successful mock send still yields one delivery", func(t *testing.T) {
		const lockID = 8801
		gate := holdDeliveryStatus(t, pool, lockID, "DELIVERED")
		defer gate.drop(t, lockID)

		notif := s.Start(t, "notification",
			"NOTIFICATION_WORKER_INTERVAL=25ms",
			"NOTIFICATION_LEASE=1s",
			"MOCK_NOTIFICATION_MIN_DELAY=1ms",
			"MOCK_NOTIFICATION_MAX_DELAY=1ms",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(notif.Logs(t), []byte(`"notification consumer active"`))
		})

		orderID := uuid.New()
		raw, _ := makeConfirmedEvent(t, orderID, uuid.New(), "Cheese", 1, 12000, "corr-kill-send")
		publishNotificationEvent(t, s, "order.confirmed", raw)

		// Wait until mock provider has recorded the send AND the worker is blocked right before saving DELIVERED.
		Eventually(t, 10*time.Second, func() bool {
			return len(mockDeliveriesForOrder(t, pool, orderID.String())) == 1 && gate.waiting(t, lockID) == 1
		})
		firstSend := mockDeliveriesForOrder(t, pool, orderID.String())[0]

		// Kill the worker and abort its in-flight DELIVERED UPDATE so the crash happens before DB commit.
		notif.Kill(t)
		gate.terminateWaiters(t, lockID)
		gate.open(t, lockID)
		gate.drop(t, lockID)

		jobsMid := orderNotificationDeliveries(t, pool, orderID.String())
		if len(jobsMid) != 1 || jobsMid[0].Status != "PROCESSING" {
			t.Fatalf("expected job still PROCESSING after kill before save, got %+v", jobsMid)
		}

		// Restart worker even with transient_failure mode: it must recover the previous
		// successful send by notification_id rather than resending or failing!
		notif.Restart(t, "MOCK_NOTIFICATION_MODE=transient_failure")
		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, orderID.String())
			return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
		})
		sentAfter := mockDeliveriesForOrder(t, pool, orderID.String())
		if len(sentAfter) != 1 || sentAfter[0].ProviderMessageID != firstSend.ProviderMessageID {
			t.Fatalf("expected single deduplicated send %s, got %+v", firstSend.ProviderMessageID, sentAfter)
		}
		if !bytes.Contains(notif.Logs(t), []byte(`"deduplicated":true`)) {
			t.Fatalf("expected deduplicated recovery log, got: %s", notif.Logs(t))
		}
		notif.Stop(t)
	})

	t.Run("expired worker cannot overwrite a newer result", func(t *testing.T) {
		// Worker 1 claims with a short lease (400ms) and stalls 1.5s before attempting a permanent failure.
		slow := s.Start(t, "notification",
			"NOTIFICATION_WORKER_INTERVAL=25ms",
			"NOTIFICATION_LEASE=400ms",
			"NOTIFICATION_DELIVERY_TIMEOUT=5s",
			"MOCK_NOTIFICATION_MODE=permanent_failure",
			"MOCK_NOTIFICATION_MIN_DELAY=1500ms",
			"MOCK_NOTIFICATION_MAX_DELAY=1500ms",
		)
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(slow.Logs(t), []byte(`"notification consumer active"`))
		})

		orderID := uuid.New()
		raw, _ := makeConfirmedEvent(t, orderID, uuid.New(), "Apples", 4, 2500, "corr-expired-lease")
		publishNotificationEvent(t, s, "order.confirmed", raw)

		// Wait until slow worker has claimed the job (status=PROCESSING).
		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, orderID.String())
			return len(jobs) == 1 && jobs[0].Status == "PROCESSING"
		})

		// Start fast Worker 2: once slow worker's 400ms lease expires, Worker 2 claims and delivers it.
		fast := s.Start(t, "notification",
			"NOTIFICATION_WORKER_INTERVAL=25ms",
			"NOTIFICATION_LEASE=5s",
			"MOCK_NOTIFICATION_MODE=normal",
			"MOCK_NOTIFICATION_MIN_DELAY=5ms",
			"MOCK_NOTIFICATION_MAX_DELAY=5ms",
		)
		Eventually(t, 10*time.Second, func() bool {
			jobs := orderNotificationDeliveries(t, pool, orderID.String())
			return len(jobs) == 1 && jobs[0].Status == "DELIVERED"
		})

		// Wait until slow worker finishes its 1.5s delay and attempts to save DEAD_LETTER, hitting the lease guard.
		Eventually(t, 10*time.Second, func() bool {
			return bytes.Contains(slow.Logs(t), []byte(`"notification lease lost"`))
		})

		// Fast worker's DELIVERED result must remain intact!
		jobs := orderNotificationDeliveries(t, pool, orderID.String())
		if len(jobs) != 1 || jobs[0].Status != "DELIVERED" || jobs[0].LastError != "" {
			t.Fatalf("expired worker overwrote newer result: %+v", jobs)
		}
		if sent := mockDeliveriesForOrder(t, pool, orderID.String()); len(sent) != 1 {
			t.Fatalf("want 1 mock delivery, got %d", len(sent))
		}
		fast.Stop(t)
		slow.Stop(t)
	})
}

func openPool(t *testing.T, databaseURL string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

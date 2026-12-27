package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"blinkut/internal/config"
	"blinkut/internal/postgres"
	"blinkut/internal/resilience"
	"blinkut/internal/telemetry"
	"blinkut/internal/webhook"
	checkoutdb "blinkut/services/checkout/db/generated"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type dispatcher struct {
	q                                    *checkoutdb.Queries
	client                               *http.Client
	target                               string
	secret                               []byte
	interval, lease, retryBase, retryCap time.Duration
	batch, concurrency, attempts         int
}

func newDispatcher(pool *pgxpool.Pool) (*dispatcher, error) {
	target := cmp.Or(os.Getenv("GATEWAY_URL"), "http://127.0.0.1:8080")
	u, err := url.Parse(target)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Trim(u.Path, "/") != "" {
		return nil, errors.New("invalid GATEWAY_URL")
	}
	secret, err := config.Secret("PAYMENT_WEBHOOK_SECRET")
	if err != nil {
		return nil, err
	}
	if secret == "" {
		return nil, errors.New("PAYMENT_WEBHOOK_SECRET is required")
	}
	d := &dispatcher{
		q: checkoutdb.New(pool), target: strings.TrimRight(target, "/") + webhook.Path,
		secret:   []byte(secret),
		interval: 200 * time.Millisecond, lease: 30 * time.Second, retryBase: time.Second, retryCap: time.Minute,
		batch: 100, concurrency: 25, attempts: 8,
		client: &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	for key, dst := range map[string]*time.Duration{
		"MOCK_DELIVERY_INTERVAL": &d.interval, "MOCK_DELIVERY_LEASE": &d.lease, "MOCK_DELIVERY_TIMEOUT": &d.client.Timeout,
		"MOCK_DELIVERY_RETRY_BASE": &d.retryBase, "MOCK_DELIVERY_RETRY_CAP": &d.retryCap,
	} {
		if *dst, err = config.Duration(key, *dst); err != nil {
			return nil, err
		}
	}
	for key, dst := range map[string]*int{
		"MOCK_DELIVERY_BATCH": &d.batch, "MOCK_DELIVERY_CONCURRENCY": &d.concurrency, "MOCK_DELIVERY_MAX_ATTEMPTS": &d.attempts,
	} {
		if *dst, err = config.PositiveInt(key, *dst); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d *dispatcher) dispatch(ctx context.Context) error {
	// Settlement does not depend on whether any delivery is attempted or accepted.
	if err := d.q.ResolveMockPayments(ctx, int32(d.batch)); err != nil {
		return err
	}
	for remaining := d.batch; remaining > 0 && ctx.Err() == nil; {
		// Lease only as many deliveries as we can send immediately.
		n := min(d.concurrency, remaining)
		rows, err := d.q.ClaimDeliveries(ctx, checkoutdb.ClaimDeliveriesParams{
			BatchSize: int32(n), Owner: postgres.UUID(uuid.New()), Ttl: d.lease.Seconds(),
			MaxAttempts: int32(d.attempts),
		})
		if err != nil {
			return err
		}
		var jobs sync.WaitGroup
		for _, row := range rows {
			_, ids := telemetry.RecordIDs(row.Payload)
			jobs.Go(func() { d.deliver(jobContext(ctx, row.CorrelationID, ids...), row) })
		}
		jobs.Wait()
		if len(rows) < n {
			break
		}
		remaining -= n
	}
	return nil
}

func (d *dispatcher) deliver(ctx context.Context, row checkoutdb.ClaimDeliveriesRow) {
	result := checkoutdb.SaveDeliveryResultParams{ID: row.ID, Owner: row.LeaseOwner, Status: "DEAD_LETTER"}
	if int(row.PreviousAttempts) >= d.attempts {
		// Last lease expired with no acknowledgement.
		result.LastError = postgres.Text("delivery lease expired")
	} else {
		status, retryAfter := d.send(ctx, row.Payload)
		if status >= 200 && status < 300 {
			result.Status = "DELIVERED"
		} else {
			result.LastError = postgres.Text("HTTP " + strconv.Itoa(status))
			if status == 0 {
				result.LastError = postgres.Text("delivery failed")
			}
			if (status == 0 || status == 408 || status == 429 || status >= 500) && int(row.AttemptCount) < d.attempts {
				result.Status = "PENDING"
				result.Delay = max(resilience.Backoff(d.retryBase, d.retryCap, row.AttemptCount-1), retryAfter).Seconds()
			}
		}
	}
	n, err := d.q.SaveDeliveryResult(ctx, result)
	if err != nil && ctx.Err() == nil {
		telemetry.Logger(ctx).Error("could not record delivery result")
	} else if n == 1 && result.Status == "DEAD_LETTER" {
		telemetry.Logger(ctx).Warn("mock delivery dead-lettered", "reason", result.LastError.String)
	}
}

func (d *dispatcher) send(ctx context.Context, body []byte) (int, time.Duration) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.target, bytes.NewReader(body))
	if err != nil {
		return 0, 0
	}
	stamp := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", "t="+stamp+",v1="+hex.EncodeToString(digest(d.secret, stamp, body)))
	telemetry.Propagate(ctx, req.Header)
	resp, err := d.client.Do(req)
	if err != nil {
		return 0, 0
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, 0
	}
	if resp.StatusCode == 429 {
		value := resp.Header.Get("Retry-After")
		if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
			return 429, time.Duration(seconds) * time.Second
		}
		if date, err := http.ParseTime(value); err == nil {
			return 429, time.Until(date)
		}
	}
	return resp.StatusCode, 0
}

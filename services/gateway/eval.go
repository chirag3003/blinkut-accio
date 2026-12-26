package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/telemetry"
	authdb "blinkut/services/gateway/db/generated"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type evalSetupRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Stock     *int64 `json:"stock"`
	Users     *int   `json:"users"`
}

type evalUserToken struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type evalSetupResponse struct {
	Users []evalUserToken `json:"users"`
}

type catalogEvalResponse struct {
	StoreID string          `json:"store_id"`
	Product json.RawMessage `json:"product"`
}

type evalHandler struct {
	pool          *pgxpool.Pool
	signer        *auth.Signer
	catalogURL    string
	inventoryURL  string
	gatewaySecret string
	client        *http.Client
	accessTTL     time.Duration
}

// errSetupConflict is Catalog's answer for a product that is inactive.
var errSetupConflict = errors.New("product is inactive")

func (h *evalHandler) setup(c fiber.Ctx) error {
	var req evalSetupRequest
	if err := decodeStrictJSON(c.Body(), &req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}
	if strings.TrimSpace(req.StoreID) == "" || strings.TrimSpace(req.ProductID) == "" ||
		req.Stock == nil || *req.Stock < 0 || req.Users == nil || *req.Users <= 0 {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"code": "INVALID_REQUEST"})
	}

	ctx := c.Context()
	log := telemetry.Logger(ctx)

	var catalogResp catalogEvalResponse
	if err := h.postInternal(ctx, h.catalogURL+"/internal/eval/setup", map[string]any{
		"store_id":   req.StoreID,
		"product_id": req.ProductID,
	}, &catalogResp); errors.Is(err, errSetupConflict) {
		return c.Status(fiber.StatusConflict).JSON(fiber.Map{"code": "PRODUCT_INACTIVE"})
	} else if err != nil {
		log.Error("catalog eval setup failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	if len(catalogResp.Product) == 0 {
		log.Error("catalog eval setup returned empty product")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}

	if err := h.postInternal(ctx, h.inventoryURL+"/internal/eval/seed", map[string]any{
		"store_id": req.StoreID,
		"stock":    *req.Stock,
		"product":  catalogResp.Product,
	}, nil); err != nil {
		log.Error("inventory eval seed failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}

	users, err := h.createEvalUsers(ctx, *req.Users)
	if err != nil {
		log.Error("auth eval user creation failed", "error", err)
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"code": "SERVICE_UNAVAILABLE"})
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(evalSetupResponse{Users: users})
}

func (h *evalHandler) postInternal(ctx context.Context, targetURL string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, h.client.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	auth.SetInternalHeaders(req, "gateway", h.gatewaySecret)
	if corrID := telemetry.CorrelationID(ctx); corrID != "" {
		req.Header.Set(telemetry.CorrelationHeader, corrID)
	}
	trace := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, trace)
	for k, v := range trace {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusConflict {
		return errSetupConflict
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("internal call %s returned %d", targetURL, resp.StatusCode)
	}
	if out != nil {
		if err := json.Unmarshal(respBody, out); err != nil {
			return err
		}
	}
	return nil
}

func (h *evalHandler) createEvalUsers(ctx context.Context, count int) ([]evalUserToken, error) {
	now := time.Now().UTC()
	expiresAt := now.Add(h.accessTTL)

	userIDs := make([]pgtype.UUID, count)
	sessionIDs := make([]pgtype.UUID, count)
	result := make([]evalUserToken, count)

	for i := range count {
		uid := uuid.New()
		sid := uuid.New()
		tok, _, err := h.signer.Sign(uid, sid, now, expiresAt)
		if err != nil {
			return nil, err
		}
		userIDs[i] = pgtype.UUID{Bytes: uid, Valid: true}
		sessionIDs[i] = pgtype.UUID{Bytes: sid, Valid: true}
		result[i] = evalUserToken{ID: uid.String(), Token: tok}
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	q := authdb.New(tx)
	nowTS := pgtype.Timestamptz{Time: now, Valid: true}
	expTS := pgtype.Timestamptz{Time: expiresAt, Valid: true}
	if err := q.BulkInsertEvaluationUsers(ctx, authdb.BulkInsertEvaluationUsersParams{
		Ids:       userIDs,
		CreatedAt: nowTS,
	}); err != nil {
		return nil, err
	}
	if err := q.BulkInsertEvaluationSessions(ctx, authdb.BulkInsertEvaluationSessionsParams{
		SessionIds: sessionIDs,
		UserIds:    userIDs,
		CreatedAt:  nowTS,
		ExpiresAt:  expTS,
	}); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return result, nil
}

func startEvalCleanup(pool *pgxpool.Pool, interval time.Duration) func() {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				runCtx, runCancel := context.WithTimeout(ctx, 5*time.Second)
				err := cleanupExpiredEvaluationAccounts(runCtx, pool, time.Now().UTC())
				runCancel()
				if err != nil && !errors.Is(err, context.Canceled) {
					slog.Warn("evaluation account cleanup failed", "error", err)
				}
			}
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}

func cleanupExpiredEvaluationAccounts(ctx context.Context, pool *pgxpool.Pool, now time.Time) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	q := authdb.New(tx)
	if _, err := q.DeleteExpiredEvaluationSessions(ctx, pgtype.Timestamptz{Time: now, Valid: true}); err != nil {
		return err
	}
	if _, err := q.DeleteOrphanEvaluationUsers(ctx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func decodeStrictJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return io.ErrUnexpectedEOF
	}
	return nil
}

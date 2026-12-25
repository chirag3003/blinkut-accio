package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"blinkut/internal/auth"
	"blinkut/internal/config"
)

// Fetch passes every item of a new snapshot to each. The caller authenticates
// with INTERNAL_SECRET_<CALLER>. Any error, such as an expired snapshot or a
// failed page, leaves an incomplete copy that must be discarded. It reads
// SNAPSHOT_FETCH_TIMEOUT, the budget of one page.
func Fetch(ctx context.Context, endpoint, caller string, each func(json.RawMessage) error) error {
	timeout, err := config.Duration("SNAPSHOT_FETCH_TIMEOUT", 15*time.Second)
	if err != nil {
		return err
	}
	key := "INTERNAL_SECRET_" + strings.ToUpper(caller)
	secret := os.Getenv(key)
	if secret == "" {
		return errors.New(key + " is required")
	}
	// A redirect must not carry the secret elsewhere.
	client := &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	defer client.CloseIdleConnections()
	for cursor := ""; ; {
		p, err := fetchPage(ctx, client, endpoint+"?cursor="+url.QueryEscape(cursor), caller, secret)
		if err != nil {
			return fmt.Errorf("snapshot page: %w", err)
		}
		for _, item := range p.Items {
			if err := each(item); err != nil {
				return fmt.Errorf("snapshot item: %w", err)
			}
		}
		if p.NextCursor == nil {
			return nil
		}
		if *p.NextCursor == "" || *p.NextCursor == cursor {
			return errors.New("snapshot cursor does not advance")
		}
		cursor = *p.NextCursor
	}
}

func fetchPage(ctx context.Context, client *http.Client, target, caller, secret string) (page, error) {
	var p page
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return p, err
	}
	auth.SetInternalHeaders(req, caller, secret)
	resp, err := client.Do(req)
	if err != nil {
		return p, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var refusal struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&refusal)
		return p, fmt.Errorf("HTTP %d %s", resp.StatusCode, refusal.Code)
	}
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return p, err
	}
	if p.Items == nil {
		return p, errors.New("response has no items")
	}
	return p, nil
}

package integration

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	DefaultGatewaySecret   = "test-gateway-secret"
	DefaultCheckoutSecret  = "test-checkout-secret"
	DefaultCatalogSecret   = "test-catalog-secret"
	DefaultInventorySecret = "test-inventory-secret"
)

func InternalAuthEnv() []string {
	return []string{
		"INTERNAL_SECRET_GATEWAY=" + DefaultGatewaySecret,
		"INTERNAL_SECRET_CHECKOUT=" + DefaultCheckoutSecret,
		"INTERNAL_SECRET_CATALOG=" + DefaultCatalogSecret,
		"INTERNAL_SECRET_INVENTORY=" + DefaultInventorySecret,
	}
}

type EvalUser struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

func EvalSetup(t *testing.T, gatewayURL, storeID, productID string, stock int64, users int) []EvalUser {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"store_id":   storeID,
		"product_id": productID,
		"stock":      stock,
		"users":      users,
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gatewayURL+"/api/eval/setup", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("eval setup: want 200, got %d: %s", resp.StatusCode, body)
	}
	validateOpenAPIMessage(t, "/api/eval/setup", http.MethodPost, resp.StatusCode, resp.Header, string(body))
	if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("eval setup Cache-Control: want no-store, got %q", cc)
	}
	var out struct {
		Users []EvalUser `json:"users"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode eval setup response: %v (%s)", err, body)
	}
	if len(out.Users) != users {
		t.Fatalf("eval setup users: want %d, got %d", users, len(out.Users))
	}
	return out.Users
}

func WriteTestKeyPEM(t *testing.T, dir, name string) (privPath, pubPath string, key *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	privPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	})
	pubDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	pubPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "PUBLIC KEY",
		Bytes: pubDER,
	})
	privPath = filepath.Join(dir, name+".priv.pem")
	pubPath = filepath.Join(dir, name+".pub.pem")
	if err := os.WriteFile(privPath, privPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pubPath, pubPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	return privPath, pubPath, key
}

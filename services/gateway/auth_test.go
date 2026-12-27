package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"blinkut/internal/config"
)

func TestLoadSignerRequiresConfiguredKey(t *testing.T) {
	_, err := loadSigner(config.Config{JWTSigningKeyID: "blinkut-key-01"})
	if err == nil {
		t.Fatal("expected an error when no signing key is configured")
	}
	for _, name := range []string{"JWT_SIGNING_KEY_FILE", "JWT_SIGNING_KEY_PEM"} {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("error should name %s: %v", name, err)
		}
	}
}

func TestLoadSignerRejectsConflictAndBadFiles(t *testing.T) {
	t.Run("conflict", func(t *testing.T) {
		const inline = "-----BEGIN RSA PRIVATE KEY-----\nfake-secret-body\n-----END RSA PRIVATE KEY-----"
		_, err := loadSigner(config.Config{
			JWTSigningKeyID:   "blinkut-key-01",
			JWTSigningKeyFile: "/tmp/some-key.pem",
			JWTSigningKeyPEM:  inline,
		})
		if err == nil {
			t.Fatal("expected error when both key file and PEM are configured")
		}
		msg := err.Error()
		for _, name := range []string{"JWT_SIGNING_KEY_FILE", "JWT_SIGNING_KEY_PEM"} {
			if !strings.Contains(msg, name) {
				t.Fatalf("error should name %s: %s", name, msg)
			}
		}
		if strings.Contains(msg, "fake-secret-body") {
			t.Fatalf("error leaked key material: %s", msg)
		}
	})

	t.Run("empty file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "empty.pem")
		if err := os.WriteFile(path, []byte("\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := loadSigner(config.Config{JWTSigningKeyID: "k1", JWTSigningKeyFile: path})
		if err == nil || !strings.Contains(err.Error(), "JWT_SIGNING_KEY_FILE") {
			t.Fatalf("expected JWT_SIGNING_KEY_FILE error, got %v", err)
		}
	})

	t.Run("missing file does not leak path", func(t *testing.T) {
		const sentinel = "secret-marker-in-path"
		_, err := loadSigner(config.Config{
			JWTSigningKeyID:   "k1",
			JWTSigningKeyFile: filepath.Join(t.TempDir(), sentinel),
		})
		if err == nil || !strings.Contains(err.Error(), "JWT_SIGNING_KEY_FILE") {
			t.Fatalf("expected JWT_SIGNING_KEY_FILE error, got %v", err)
		}
		if strings.Contains(err.Error(), sentinel) {
			t.Fatalf("error leaked path: %s", err.Error())
		}
	})
}

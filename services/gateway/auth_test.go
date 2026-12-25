package main

import (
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

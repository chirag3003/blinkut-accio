package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNewDispatcherSecretFile(t *testing.T) {
	write := func(name, body string) string {
		path := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("missing", func(t *testing.T) {
		t.Setenv("PAYMENT_WEBHOOK_SECRET", "")
		t.Setenv("PAYMENT_WEBHOOK_SECRET_FILE", "")
		if _, err := newDispatcher(nil); err == nil || !strings.Contains(err.Error(), "PAYMENT_WEBHOOK_SECRET") {
			t.Fatalf("expected PAYMENT_WEBHOOK_SECRET error, got %v", err)
		}
	})

	t.Run("file trims trailing newline", func(t *testing.T) {
		t.Setenv("PAYMENT_WEBHOOK_SECRET", "")
		t.Setenv("PAYMENT_WEBHOOK_SECRET_FILE", write("webhook", "whsec_from_file\r\n"))
		d, err := newDispatcher(nil)
		if err != nil {
			t.Fatalf("newDispatcher from file: %v", err)
		}
		if string(d.secret) != "whsec_from_file" {
			t.Fatalf("secret = %q, want whsec_from_file", d.secret)
		}
	})

	t.Run("conflict fails without leaking secret", func(t *testing.T) {
		const direct = "whsec_direct_secret"
		const fromFile = "whsec_file_secret"
		t.Setenv("PAYMENT_WEBHOOK_SECRET", direct)
		t.Setenv("PAYMENT_WEBHOOK_SECRET_FILE", write("webhook", fromFile+"\n"))
		_, err := newDispatcher(nil)
		if err == nil || !strings.Contains(err.Error(), "PAYMENT_WEBHOOK_SECRET_FILE") {
			t.Fatalf("expected conflict error, got %v", err)
		}
		if strings.Contains(err.Error(), direct) || strings.Contains(err.Error(), fromFile) {
			t.Fatalf("error leaked secret: %s", err.Error())
		}
	})
}

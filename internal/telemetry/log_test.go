package telemetry

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// No service logs these today, which is why the real flows cannot show that
// the logger would catch them.
func TestLoggerRedacts(t *testing.T) {
	jwt := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"
	payload := `{"event_id":"e1","payment_id":"pay_7f","amount":4999}`
	for name, args := range map[string][]any{
		"token in an error":   {"error", errors.New("bad token " + jwt)},
		"bearer header":       {"detail", "Authorization: Bearer opaque-credential"},
		"code by key":         {"otp", "480275"},
		"code in JSON":        {"error", errors.New(`cannot decode {"otp":"480275"}`)},
		"cookie":              {"detail", "Cookie: refresh_token=opaque-credential; Path=/"},
		"refresh token key":   {"refresh_token", "opaque-credential"},
		"webhook signature":   {"detail", "t=1700000000,v1=" + strings.Repeat("ab", 32)},
		"phone":               {"error", errors.New("no account for +919812345678")},
		"phone by key":        {"phone", "9812345678"},
		"payment payload":     {"error", errors.New("cannot parse " + payload)},
		"payload bytes":       {"data", []byte(payload)},
		"structured value":    {"request", struct{ OTP string }{"480275"}},
		"password in a URL":   {"error", errors.New("dial postgres://app:opaque-credential@db:5432/x")},
		"private key":         {"detail", "-----BEGIN PRIVATE KEY-----\nopaque-credential\n-----END PRIVATE KEY-----"},
		"secret in the text":  {"detail", "password=opaque-credential"},
		"attribute of a With": {slog.Group("request", "authorization", "opaque-credential")},
	} {
		var out bytes.Buffer
		log := NewLogger(&out, "test")
		log.Error("failed "+name, args...)
		log.With(args...).Error("failed again")
		log.Error("failed with "+jwt+" for +919812345678", "n", 1)
		for _, secret := range []string{jwt, "opaque-credential", "480275", "9812345678", "pay_7f", strings.Repeat("ab", 32), "cGF5X"} {
			if strings.Contains(out.String(), secret) {
				t.Errorf("%s: %q was logged: %s", name, secret, out.String())
			}
		}
		if !strings.Contains(out.String(), `"severity":"ERROR"`) || !strings.Contains(out.String(), `"message":"failed `) {
			t.Errorf("%s: %s", name, out.String())
		}
	}
}

// Ordinary values must stay readable.
func TestLoggerKeepsIDs(t *testing.T) {
	var out bytes.Buffer
	ctx := With(WithCorrelationID(t.Context(), "support-4711"), "order_id", "0b9f6c1e-0000-4000-8000-919812345678")
	previous := slog.Default()
	slog.SetDefault(NewLogger(&out, "test"))
	t.Cleanup(func() { slog.SetDefault(previous) })
	Annotate(ctx, "event_id", "evt_1")
	Logger(ctx).Info("payment receipt applied", "order_id", "given-by-the-caller", "attempts", 3)

	want := `"message":"payment receipt applied","service":"test","environment":"local","order_id":"given-by-the-caller","attempts":3,"correlation_id":"support-4711","event_id":"evt_1"}`
	if !strings.Contains(out.String(), want) || strings.Contains(out.String(), "trace_id") {
		t.Fatalf("logged %s, want ...%s", out.String(), want)
	}
}

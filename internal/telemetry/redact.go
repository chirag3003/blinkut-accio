package telemetry

import (
	"fmt"
	"log/slog"
	"regexp"
	"strings"
)

const redacted = "[REDACTED]"

// sensitiveKeys are parts of attribute names whose values are never written.
var sensitiveKeys = []string{"authorization", "cookie", "otp", "password", "payload", "phone", "secret", "signature", "token"}

// secretShapes find private data inside text, such as an error message. What
// the first group matched is kept, and the rest is redacted.
var secretShapes = []*regexp.Regexp{
	regexp.MustCompile(`()eyJ[A-Za-z0-9_-]{6,}(?:\.[A-Za-z0-9_-]*)*`),            // JWT
	regexp.MustCompile(`(?i)(\bbearer )[^\s"',]+`),                               // Authorization
	regexp.MustCompile(`()-----BEGIN [A-Z ]*PRIVATE KEY-----(?s:.)*`),            // Signing key
	regexp.MustCompile(`(://)[^/\s"@]*:[^/\s"@]*@`),                              // Password in a URL
	regexp.MustCompile(`()\bv1=[0-9a-fA-F]{16,}`),                                // Webhook signature
	regexp.MustCompile(`()\+[1-9]\d{7,14}\b`),                                    // Phone number
	regexp.MustCompile(`()\{[^{}]*"(?:payment_id|payment_attempt_id)"(?s:.)*\}`), // Payment payload
	regexp.MustCompile(`(?i)\b((?:otp|password|secret|signature|[a-z_]*token)=)[^\s&;"',]+`),
	regexp.MustCompile(`(?i)("(?:otp|phone|password|secret|signature|[a-z_]*token)"\s*:\s*)(?:"(?:[^"\\]|\\.)*"|\d+)`),
}

// Redact removes tokens, codes, cookies, signatures, secrets, phone numbers
// and payment payloads from text. The shared logger does so itself; text put
// elsewhere, such as on a span, has to pass through here.
func Redact(text string) string {
	// Most values are IDs and words, which no shape can match: each shape needs
	// one of these.
	if !strings.ContainsAny(text, " +=:{") && !strings.Contains(text, "eyJ") {
		return text
	}
	for _, shape := range secretShapes {
		text = shape.ReplaceAllString(text, "${1}"+redacted)
	}
	return text
}

// replaceAttr names the fields as Flow 08 does and redacts every value. A value
// that cannot be read as text, such as a struct or bytes, is left out whole.
func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 {
		switch a.Key {
		case slog.TimeKey:
			a.Key = "timestamp"
			return a
		case slog.LevelKey:
			a.Key = "severity"
			return a
		case slog.MessageKey:
			a.Key = "message"
		}
	}
	key := strings.ToLower(a.Key)
	for _, part := range sensitiveKeys {
		if strings.Contains(key, part) {
			return slog.String(a.Key, redacted)
		}
	}
	switch a.Value.Kind() {
	case slog.KindString:
		a.Value = slog.StringValue(Redact(a.Value.String()))
	case slog.KindAny:
		text := redacted
		switch v := a.Value.Any().(type) {
		case error:
			text = Redact(v.Error())
		case fmt.Stringer:
			text = Redact(v.String())
		}
		a.Value = slog.StringValue(text)
	}
	return a
}

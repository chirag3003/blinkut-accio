package main

import "testing"

func TestNormalizePhone(t *testing.T) {
	valid := map[string]string{
		"+919876543210":      "+919876543210",
		" +91 98765 43210 ":  "+919876543210",
		"+91 (98765) 432-10": "+919876543210",
		"0091 98765.43210":   "+919876543210",
		"9876543210":         "+919876543210",
		"+14155552671":       "+14155552671",
		"+442071838750":      "+442071838750",
		"+123456789012345":   "+123456789012345",
		"+1 (415) 555-2671":  "+14155552671",
		"+65 6123 4567":      "+6561234567",
	}
	for in, want := range valid {
		got, err := normalizePhone(in)
		if err != nil || got != want {
			t.Errorf("normalizePhone(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	invalid := []string{
		"", "   ", "+", "12345", "+0123456789", "+1234567", "+1234567890123456",
		"98765 4321", "5876543210", "+91987654321", "+9198765432101", "+915876543210",
		"++919876543210", "+91-98765-4321x", "+91 98765 43210 ext 1", "919876543210a",
		"+91\u0669876543210", "0919876543210", "+91 98765 43210" + string(make([]byte, 40)),
	}
	for _, in := range invalid {
		if got, err := normalizePhone(in); err == nil {
			t.Errorf("normalizePhone(%q) = %q; want error", in, got)
		}
	}
}

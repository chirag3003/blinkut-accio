package main

import (
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
)

func TestParseTrustedProxies(t *testing.T) {
	p, err := parseTrustedProxies("")
	if err != nil {
		t.Fatalf("empty config: %v", err)
	}
	if len(p.prefixes) != 0 {
		t.Fatalf("want 0 prefixes, got %d", len(p.prefixes))
	}

	p, err = parseTrustedProxies("127.0.0.1, 10.0.0.0/8, ::1, 2001:db8::/32")
	if err != nil {
		t.Fatalf("valid list: %v", err)
	}
	if len(p.prefixes) != 4 {
		t.Fatalf("want 4 prefixes, got %d", len(p.prefixes))
	}

	for _, bad := range []string{"not-an-ip", "10.0.0.0/99", "127.0.0.1,"} {
		if _, err := parseTrustedProxies(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestClientIPResolution(t *testing.T) {
	cases := []struct {
		name    string
		trusted string
		xff     []string
		want    string
	}{
		{
			name:    "no trusted proxies ignores forged XFF",
			trusted: "",
			xff:     []string{"203.0.113.9"},
			want:    "0.0.0.0",
		},
		{
			name:    "untrusted peer ignores forged XFF",
			trusted: "10.0.0.0/8",
			xff:     []string{"203.0.113.9"},
			want:    "0.0.0.0",
		},
		{
			name:    "trusted peer uses rightmost untrusted XFF entry",
			trusted: "0.0.0.0/32",
			xff:     []string{"198.51.100.1, 203.0.113.9"},
			want:    "203.0.113.9",
		},
		{
			name:    "trusted proxy chain skips trusted hops and ignores spoofed leftmost",
			trusted: "0.0.0.0/32, 10.0.0.0/8",
			xff:     []string{"1.2.3.4, 198.51.100.5, 10.0.0.2"},
			want:    "198.51.100.5",
		},
		{
			name:    "multiple XFF headers combined in order",
			trusted: "0.0.0.0/32, 10.0.0.0/8",
			xff:     []string{"1.2.3.4, 198.51.100.7", "10.1.2.3"},
			want:    "198.51.100.7",
		},
		{
			name:    "malformed rightmost XFF falls back to peer",
			trusted: "0.0.0.0/32",
			xff:     []string{"198.51.100.5, garbage"},
			want:    "0.0.0.0",
		},
		{
			name:    "empty XFF from trusted proxy returns peer",
			trusted: "0.0.0.0/32",
			xff:     nil,
			want:    "0.0.0.0",
		},
		{
			name:    "ipv4-mapped ipv6 in XFF is unmapped",
			trusted: "0.0.0.0/32",
			xff:     []string{"::ffff:203.0.113.42"},
			want:    "203.0.113.42",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proxies, err := parseTrustedProxies(tc.trusted)
			if err != nil {
				t.Fatal(err)
			}
			app := fiber.New()
			var got string
			app.Get("/", func(c fiber.Ctx) error {
				got = proxies.clientIP(c)
				return c.SendStatus(fiber.StatusOK)
			})
			req := httptest.NewRequest("GET", "/", nil)
			for _, v := range tc.xff {
				req.Header.Add("X-Forwarded-For", v)
			}
			resp, err := app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if got != tc.want {
				t.Fatalf("clientIP() = %q, want %q", got, tc.want)
			}
		})
	}
}

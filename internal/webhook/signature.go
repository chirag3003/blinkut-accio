// Package webhook checks the public wire format shared by Gateway and Checkout.
// Only Checkout authenticates the message.
package webhook

import (
	"crypto/sha256"
	"encoding/hex"
	"mime"
	"strconv"
	"strings"
	"time"

	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

const Path = "/api/payments/webhook"

type Signature struct {
	Timestamp string
	Digest    []byte
}

func Check(next func(fiber.Ctx, Signature) error) (fiber.Handler, error) {
	maxBytes, err := config.PositiveInt("WEBHOOK_MAX_BYTES", 16<<10)
	if err != nil {
		return nil, err
	}
	window, err := config.Duration("WEBHOOK_SIGNATURE_WINDOW", 5*time.Minute)
	if err != nil {
		return nil, err
	}
	return func(c fiber.Ctx) error {
		if len(c.BodyRaw()) > maxBytes {
			return c.SendStatus(413)
		}
		if media, _, err := mime.ParseMediaType(c.Get("Content-Type")); err != nil || media != "application/json" {
			return c.SendStatus(415)
		}
		sig, ok := parse(c.Get("X-Signature"), time.Now().Unix(), int64(window/time.Second))
		if !ok || len(c.Request().Header.PeekAll("X-Signature")) != 1 {
			return c.SendStatus(401)
		}
		return next(c, sig)
	}, nil
}

func parse(header string, now, window int64) (Signature, bool) {
	value, ok := strings.CutPrefix(header, "t=")
	stamp, hexDigest, found := strings.Cut(value, ",v1=")
	if !ok || !found || len(hexDigest) != 2*sha256.Size {
		return Signature{}, false
	}
	t, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || t < now-window || t > now+window || strconv.FormatInt(t, 10) != stamp {
		return Signature{}, false
	}
	digest, err := hex.DecodeString(hexDigest)
	return Signature{Timestamp: stamp, Digest: digest}, err == nil
}

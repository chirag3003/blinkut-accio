package main

import (
	"crypto/rsa"
	"fmt"
	"log/slog"
	"os"

	"blinkut/internal/auth"
	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

func loadSigner(cfg config.Config) (*auth.Signer, error) {
	var (
		priv *rsa.PrivateKey
		err  error
	)
	switch {
	case cfg.JWTSigningKeyFile != "":
		data, readErr := os.ReadFile(cfg.JWTSigningKeyFile)
		if readErr != nil {
			return nil, fmt.Errorf("read JWT_SIGNING_KEY_FILE: %w", readErr)
		}
		priv, err = auth.ParseRSAPrivateKeyPEM(data)
		if err != nil {
			return nil, fmt.Errorf("parse JWT_SIGNING_KEY_FILE: %w", err)
		}
	case cfg.JWTSigningKeyPEM != "":
		priv, err = auth.ParseRSAPrivateKeyPEM([]byte(cfg.JWTSigningKeyPEM))
		if err != nil {
			return nil, fmt.Errorf("parse JWT_SIGNING_KEY_PEM: %w", err)
		}
	default:
		slog.Warn("using ephemeral JWT signing key", "kid", cfg.JWTSigningKeyID)
		priv, err = auth.GenerateRSAKey()
		if err != nil {
			return nil, fmt.Errorf("generate ephemeral RSA key: %w", err)
		}
	}

	extra := make(map[string]*rsa.PublicKey, len(cfg.JWTExtraPublicKeyFiles))
	for kid, path := range cfg.JWTExtraPublicKeyFiles {
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil, fmt.Errorf("read extra public key %q: %w", kid, readErr)
		}
		pub, parseErr := auth.ParseRSAPublicKeyPEM(data)
		if parseErr != nil {
			return nil, fmt.Errorf("parse extra public key %q: %w", kid, parseErr)
		}
		extra[kid] = pub
	}
	return auth.NewSigner(cfg.JWTSigningKeyID, priv, extra)
}

func jwksHandler(signer *auth.Signer) fiber.Handler {
	return func(c fiber.Ctx) error {
		return c.JSON(signer.JWKS())
	}
}

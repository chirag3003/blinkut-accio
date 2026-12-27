package main

import (
	"crypto/rsa"
	"errors"
	"fmt"
	"os"
	"strings"

	"blinkut/internal/auth"
	"blinkut/internal/config"

	"github.com/gofiber/fiber/v3"
)

func loadSigner(cfg config.Config) (*auth.Signer, error) {
	if cfg.JWTSigningKeyFile != "" && cfg.JWTSigningKeyPEM != "" {
		return nil, errors.New("JWT_SIGNING_KEY_FILE and JWT_SIGNING_KEY_PEM must not both be set")
	}
	var (
		priv *rsa.PrivateKey
		err  error
	)
	switch {
	case cfg.JWTSigningKeyFile != "":
		data, readErr := os.ReadFile(cfg.JWTSigningKeyFile)
		if readErr != nil {
			var pathErr *os.PathError
			if errors.As(readErr, &pathErr) {
				return nil, fmt.Errorf("read JWT_SIGNING_KEY_FILE: %w", pathErr.Err)
			}
			return nil, errors.New("read JWT_SIGNING_KEY_FILE: cannot read file")
		}
		if strings.TrimSpace(string(data)) == "" {
			return nil, errors.New("JWT_SIGNING_KEY_FILE is empty")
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
		// Every replica must sign with the same key, so never invent one.
		return nil, errors.New("JWT signing key is not configured: set JWT_SIGNING_KEY_FILE or JWT_SIGNING_KEY_PEM")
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

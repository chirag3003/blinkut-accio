package main

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"time"

	"blinkut/internal/auth"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
)

const (
	refreshCookieName = "refresh_token"
	refreshCookiePath = "/api/auth"
)

type accessTokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	ExpiresIn   int    `json:"expires_in"`
}

type signInUser struct {
	ID        string  `json:"id"`
	Name      *string `json:"name"`
	IsNewUser bool    `json:"is_new_user"`
}

type signInResponse struct {
	accessTokenResponse
	User signInUser `json:"user"`
}

// newRefreshToken returns an opaque token of 32 random bytes, base64url
// encoded, and the digest stored in auth.sessions.
func newRefreshToken() (string, []byte, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", nil, err
	}
	token := base64.RawURLEncoding.EncodeToString(raw)
	return token, refreshTokenDigest(token), nil
}

// refreshTokenDigest is the SHA-256 of the cookie value, as stored.
func refreshTokenDigest(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// issueAccessToken signs a fresh JWT for a session. Expiry is capped at the
// session's absolute expiry. It returns the token and its lifetime in seconds.
func issueAccessToken(signer *auth.Signer, ttl time.Duration, userID, sessionID uuid.UUID, now, sessionExpiry time.Time) (accessTokenResponse, error) {
	exp := now.Add(ttl)
	if sessionExpiry.Before(exp) {
		exp = sessionExpiry
	}
	token, _, err := signer.Sign(userID, sessionID, now, exp)
	if err != nil {
		return accessTokenResponse{}, err
	}
	return accessTokenResponse{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresIn:   max(0, int(exp.Unix()-now.Unix())),
	}, nil
}

// writeSignIn returns the access token and user, and sets the refresh cookie.
// The refresh token never appears in JSON.
func (s *signIn) writeSignIn(c fiber.Ctx, sess customerSession) error {
	now := time.Now().UTC()
	access, err := issueAccessToken(s.signer, s.cfg.AccessTTL, sess.UserID, sess.SessionID, now, sess.ExpiresAt)
	if err != nil {
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	c.Cookie(&fiber.Cookie{
		Name:     refreshCookieName,
		Value:    sess.RefreshToken,
		Path:     refreshCookiePath,
		MaxAge:   seconds(sess.ExpiresAt.Sub(now).Milliseconds()),
		Expires:  sess.ExpiresAt,
		Secure:   true,
		HTTPOnly: true,
		SameSite: fiber.CookieSameSiteStrictMode,
	})
	c.Set("Cache-Control", "no-store")
	return c.JSON(signInResponse{
		accessTokenResponse: access,
		User:                signInUser{ID: sess.UserID.String(), Name: sess.Name, IsNewUser: sess.IsNewUser},
	})
}

// clearRefreshCookie deletes the refresh cookie using its original path and
// Max-Age=0 (represented by MaxAge: -1 in Fiber/fasthttp).
func clearRefreshCookie(c fiber.Ctx) {
	c.Cookie(&fiber.Cookie{
		Name:     refreshCookieName,
		Value:    "",
		Path:     refreshCookiePath,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
		Secure:   true,
		HTTPOnly: true,
		SameSite: fiber.CookieSameSiteStrictMode,
	})
}

package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"math"
	"net/netip"
	"strconv"
	"time"

	"blinkut/internal/telemetry"

	"github.com/gofiber/fiber/v3"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

var (
	//go:embed scripts/otp_request.lua
	otpRequestSource string
	otpRequestScript = goredis.NewScript(otpRequestSource)

	//go:embed scripts/otp_verify.lua
	otpVerifySource string
	otpVerifyScript = goredis.NewScript(otpVerifySource)
)

type otpRequestBody struct {
	Phone string `json:"phone"`
}

type otpChallenge struct {
	ChallengeID string `json:"challenge_id"`
	ExpiresIn   int    `json:"expires_in"`
	ResendAfter int    `json:"resend_after"`
}

type otpVerifyBody struct {
	ChallengeID string `json:"challenge_id"`
	OTP         string `json:"otp"`
}

// otpCode returns the code to deliver, or false when no delivery is available.
func (s *signIn) otpCode() (string, bool) {
	if s.cfg.MockEnabled {
		return s.cfg.MockCode, true
	}
	// A delivery provider would send a random code instead, e.g.:
	//   n, err := rand.Int(rand.Reader, big.NewInt(1_000_000)) // crypto/rand
	//   code := fmt.Sprintf("%06d", n.Int64())                 // keeps leading zeros
	return "", false
}

// requestOTP implements Flow 01 §1.1. The response never depends on whether
// an account exists, and PostgreSQL is not consulted.
func (s *signIn) requestOTP(c fiber.Ctx) error {
	var body otpRequestBody
	if err := decodeStrictJSON(c.Body(), &body); err != nil {
		return errorResponse(c, fiber.StatusBadRequest, "INVALID_REQUEST")
	}
	phone, err := normalizePhone(body.Phone)
	if err != nil {
		return errorResponse(c, fiber.StatusBadRequest, "INVALID_PHONE")
	}
	ctx := c.Context()
	log := telemetry.Logger(ctx)
	code, ok := s.otpCode()
	if !ok {
		log.Warn("otp delivery unavailable")
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	challengeID := uuid.NewString()
	phoneDigest := s.phoneDigest(phone)
	rctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()
	reply, err := otpRequestScript.Run(rctx, s.redis, []string{
		"auth:limit:ip:" + clientIP(c),
		"auth:limit:phone:" + phoneDigest,
		"auth:cooldown:" + phoneDigest,
		"auth:active:" + phoneDigest,
		otpKey(challengeID),
	},
		s.cfg.IPLimit, s.cfg.PhoneLimit, s.cfg.LimitWindow.Milliseconds(),
		s.cfg.ResendCooldown.Milliseconds(), s.cfg.OTPTTL.Milliseconds(),
		challengeID, phone, phoneDigest, s.otpDigest(challengeID, code),
	).Slice()
	outcome, nums, err := parseReply(reply, err, 6)
	if err != nil {
		log.Error("otp request store failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	ipCount, ipReset, phoneCount, phoneReset, retry := nums[0], nums[1], nums[2], nums[3], nums[4]

	// Report whichever limit is closer to exhaustion, or the one refusing.
	limit, remaining, reset := s.cfg.PhoneLimit, s.cfg.PhoneLimit-int(phoneCount), phoneReset
	switch {
	case outcome == "cooldown":
		limit, remaining, reset = 1, 0, retry
	case outcome == "ip" || (outcome != "phone" && s.cfg.IPLimit-int(ipCount) < remaining):
		limit, remaining, reset = s.cfg.IPLimit, s.cfg.IPLimit-int(ipCount), ipReset
	}
	setRateLimitHeaders(c, limit, max(0, remaining), reset)

	switch outcome {
	case "ok":
		// Mock delivery sends nothing; a provider call would go here.
		log.Info("otp challenge issued")
		c.Set("Cache-Control", "no-store")
		return c.JSON(otpChallenge{
			ChallengeID: challengeID,
			ExpiresIn:   seconds(s.cfg.OTPTTL.Milliseconds()),
			ResendAfter: seconds(s.cfg.ResendCooldown.Milliseconds()),
		})
	case "ip", "phone", "cooldown":
		log.Info("otp request limited", "limit", outcome)
		c.Set("Retry-After", strconv.Itoa(seconds(retry)))
		return errorResponse(c, fiber.StatusTooManyRequests, "RATE_LIMIT_EXCEEDED")
	default:
		log.Error("otp request store failed", "error", "unexpected outcome")
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
}

// verifyOTP implements Flow 01 §1.2: consume the challenge once in Redis,
// then find or create the Customer and a session, and issue tokens.
func (s *signIn) verifyOTP(c fiber.Ctx) error {
	var body otpVerifyBody
	if err := decodeStrictJSON(c.Body(), &body); err != nil || !isOTP(body.OTP) {
		return errorResponse(c, fiber.StatusBadRequest, "INVALID_REQUEST")
	}
	parsed, err := uuid.Parse(body.ChallengeID)
	if err != nil {
		return errorResponse(c, fiber.StatusBadRequest, "INVALID_REQUEST")
	}
	challengeID := parsed.String()
	ctx := c.Context()
	log := telemetry.Logger(ctx)

	phone, retry, err := s.consumeChallenge(ctx, challengeID, body.OTP)
	switch {
	case errors.Is(err, errInvalidOTP):
		log.Info("otp verification failed")
		return errorResponse(c, fiber.StatusUnauthorized, "INVALID_OTP")
	case errors.Is(err, errOTPExhausted):
		log.Info("otp challenge exhausted")
		setRateLimitHeaders(c, s.cfg.MaxFailures, 0, retry)
		c.Set("Retry-After", strconv.Itoa(seconds(retry)))
		return errorResponse(c, fiber.StatusTooManyRequests, "OTP_ATTEMPTS_EXCEEDED")
	case err != nil:
		log.Error("otp verification store failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}

	// The challenge is consumed: any failure from here requires a new code.
	sess, err := s.createSession(ctx, phone, c.Get(fiber.HeaderUserAgent), clientIP(c))
	if errors.Is(err, errAccountDisabled) {
		log.Info("sign-in refused for disabled account")
		return errorResponse(c, fiber.StatusForbidden, "ACCOUNT_DISABLED")
	}
	if err != nil {
		log.Error("session persistence failed", "error", err)
		return errorResponse(c, fiber.StatusServiceUnavailable, "SERVICE_UNAVAILABLE")
	}
	log.Info("customer signed in", "user_id", sess.UserID.String(), "session_id", sess.SessionID.String(), "new_user", sess.IsNewUser)
	return s.writeSignIn(c, sess)
}

var (
	errInvalidOTP   = errors.New("invalid, expired, superseded or used code")
	errOTPExhausted = errors.New("too many incorrect codes")
)

// consumeChallenge returns the verified phone, or errInvalidOTP, or
// errOTPExhausted with the milliseconds until a new code can be requested.
func (s *signIn) consumeChallenge(ctx context.Context, challengeID, code string) (string, int64, error) {
	rctx, cancel := context.WithTimeout(ctx, s.cfg.StoreTimeout)
	defer cancel()
	key := otpKey(challengeID)
	phoneDigest, err := s.redis.HGet(rctx, key, "phone_digest").Result()
	if errors.Is(err, goredis.Nil) {
		return "", 0, errInvalidOTP
	}
	if err != nil {
		return "", 0, err
	}
	reply, err := otpVerifyScript.Run(rctx, s.redis,
		[]string{key, "auth:active:" + phoneDigest, "auth:cooldown:" + phoneDigest},
		challengeID, s.otpDigest(challengeID, code), s.cfg.MaxFailures, phoneDigest,
	).Slice()
	if err != nil {
		return "", 0, err
	}
	if len(reply) == 0 {
		return "", 0, errors.New("unexpected verify script reply")
	}
	switch outcome, _ := reply[0].(string); outcome {
	case "ok":
		if phone, ok := reply[len(reply)-1].(string); ok && len(reply) == 2 && phone != "" {
			return phone, 0, nil
		}
	case "invalid":
		return "", 0, errInvalidOTP
	case "exhausted":
		retry, _ := reply[len(reply)-1].(int64)
		return "", retry, errOTPExhausted
	}
	return "", 0, errors.New("unexpected verify script reply")
}

// parseReply splits a Lua reply of an outcome followed by integers.
func parseReply(reply []any, err error, n int) (string, []int64, error) {
	if err != nil {
		return "", nil, err
	}
	if len(reply) != n {
		return "", nil, errors.New("unexpected script reply")
	}
	outcome, ok := reply[0].(string)
	if !ok {
		return "", nil, errors.New("unexpected script reply")
	}
	nums := make([]int64, 0, n-1)
	for _, v := range reply[1:] {
		i, ok := v.(int64)
		if !ok {
			return "", nil, errors.New("unexpected script reply")
		}
		nums = append(nums, i)
	}
	return outcome, nums, nil
}

func setRateLimitHeaders(c fiber.Ctx, limit, remaining int, resetMS int64) {
	resetAt := time.Now().UTC().Unix() + int64(seconds(resetMS))
	c.Set("X-RateLimit-Limit", strconv.Itoa(limit))
	c.Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
	c.Set("X-RateLimit-Reset", strconv.FormatInt(resetAt, 10))
}

// clientIP is the connection's address. Trusted proxy handling belongs to
// Flow 07; forwarding headers are never trusted here.
func clientIP(c fiber.Ctx) string {
	if addr, err := netip.ParseAddr(c.IP()); err == nil {
		return addr.Unmap().String()
	}
	return c.IP()
}

func (s *signIn) phoneDigest(phone string) string {
	return s.hmacHex("phone:" + phone)
}

// otpDigest is HMAC-SHA256(otp_secret, challenge_id + ":" + otp).
func (s *signIn) otpDigest(challengeID, code string) string {
	return s.hmacHex(challengeID + ":" + code)
}

func (s *signIn) hmacHex(msg string) string {
	mac := hmac.New(sha256.New, s.cfg.secret)
	mac.Write([]byte(msg))
	return hex.EncodeToString(mac.Sum(nil))
}

func otpKey(challengeID string) string { return "auth:otp:" + challengeID }

func isOTP(code string) bool {
	if len(code) != 6 {
		return false
	}
	for i := range len(code) {
		if code[i] < '0' || code[i] > '9' {
			return false
		}
	}
	return true
}

// seconds rounds milliseconds up to whole seconds, at least one.
func seconds(ms int64) int {
	return max(1, int(math.Ceil(float64(ms)/1000)))
}

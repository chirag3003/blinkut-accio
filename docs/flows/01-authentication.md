# Flow 01 — Authentication and onboarding

[All flows](README.md) · **Design finalized** · Implementation pending

Guests can browse stores and products. **Reserving stock requires a verified
user.** The Gateway owns authentication, the `auth` PostgreSQL schema and the
JWT signing key. Each login creates an independent device session.

## HTTP contract

All paths below are relative to the Gateway. JSON examples use placeholder IDs.
Protected requests send `Authorization: Bearer <access_token>`.

| Method and path | Credential | Success |
| --- | --- | --- |
| `POST /api/auth/otp/request` | Public, IP and phone limits | `200` challenge |
| `POST /api/auth/otp/verify` | Challenge ID and OTP | `200` access token, user and refresh cookie |
| `POST /api/auth/refresh` | Refresh cookie | `200` new access token |
| `POST /api/auth/logout` | Bearer | `204` current session revoked |
| `POST /api/auth/logout-all` | Bearer | `204` all existing sessions revoked |
| `GET /.well-known/jwks.json` | Public | `200` public signing keys |
| `POST /api/eval/setup` | Only available with `EVAL_ENABLED=true` | `200` seeded users and access tokens |

## 1.1 Request an OTP

```http
POST /api/auth/otp/request
Content-Type: application/json

{"phone":"+919876543210"}
```

```json
{"challenge_id":"<uuid>","expires_in":300,"resend_after":30}
```

1. Normalize the phone number to E.164. Reject invalid input with `400`.
2. Enforce the limits below. Use a keyed digest of the normalized phone for Redis keys.
3. Generate a fresh challenge UUID. Store the OTP digest and replace the phone's
   active challenge atomically. Resending invalidates the previous challenge.
4. Return the same response shape for new and existing users. No PostgreSQL lookup.

| Policy | Limit |
| --- | --- |
| OTP | Six digits, valid for 5 minutes |
| Resend | Once per 30 seconds per phone |
| Requests | 5 per phone and 30 per IP per 15 minutes |
| Verification | 3 incorrect attempts per challenge |

**Demo delivery:** `MOCK_OTP_ENABLED=true` uses `MOCK_OTP_CODE=123456` in
isolated demo environments. Keep a commented `crypto/rand` alternative beside
the generator for future random six-digit codes, including leading zeros.
With mock mode off and no delivery provider configured, return `503`.
Never return the code in the API response or log it.

## 1.2 Verify and register

```http
POST /api/auth/otp/verify
Content-Type: application/json

{"challenge_id":"<uuid>","otp":"123456"}
```

```json
{
  "access_token": "<jwt>",
  "token_type": "Bearer",
  "expires_in": 900,
  "user": {"id": "<uuid>", "name": null, "is_new_user": true}
}
```

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Redis
    participant P as PostgreSQL
    C->>G: Request OTP for phone
    G->>R: Check limits and replace active challenge
    G-->>C: Challenge ID and expiry
    C->>G: Submit challenge ID and OTP
    G->>R: Verify and consume in one Lua script
    alt Invalid, expired, superseded or used
        G-->>C: 401 or 429 on attempt limit
    else Valid
        R-->>G: Verified phone
        G->>P: Find or create user and insert session in one transaction
        P-->>G: Commit user and session IDs
        G-->>C: Access JWT, user and refresh cookie
    end
```

- The Gateway computes `HMAC-SHA256(otp_secret, challenge_id + ":" + otp)`.
  Redis Lua verifies the challenge is still current, compares the digest and
  increments failures without extending the TTL. Invalidate on the third miss.
- Consume a successful challenge **once**. Concurrent submissions produce at
  most one session. If persistence fails after consumption, return `503` and
  require a new challenge.
- Insert the user on first login; resolve a phone uniqueness conflict to the
  existing user. Set `is_new_user` from the insert result. Reject disabled
  accounts with `403`. Never overwrite a returning user's profile.

## 1.3 Issue tokens

| | Access token | Refresh token |
| --- | --- | --- |
| Format | RS256 JWT | Opaque, 32 random bytes encoded as base64url |
| Lifetime | 15 minutes maximum | 30 days from login, absolute |
| Client | Bearer header | `HttpOnly; Secure; SameSite=Strict; Path=/api/auth` cookie named `refresh_token` |
| Server | Verify locally, check revoked `sid` at Gateway | Store only the SHA-256 digest in `auth.sessions` |

JWT header: `alg=RS256`, `typ=JWT`, `kid=<signing-key-id>`.

| Claims | Value |
| --- | --- |
| `sub`, `sid` | User UUID and session UUID |
| `jti` | Fresh UUID per access token |
| `iss`, `aud`, `role` | `blinkut`, `blinkut-api`, `customer` |
| `iat`, `exp` | Unix seconds. Cap `exp` at the session expiry. |

Keep phone numbers and other profile data out of JWTs. Return token responses
with `Cache-Control: no-store`. Never put refresh tokens in JSON.

## 1.4 Refresh a device session

`POST /api/auth/refresh` uses the cookie and an empty body. Check the browser
origin against the permitted frontend origin before accepting the cookie.

1. Hash the cookie and find the session by digest. Lock the session row and
   recheck revocation, expiry and user status before issuing a token.
2. Update `last_used_at`. Issue a new JWT with the same `sub` and `sid` and
   a new `jti`. Commit before returning it.
3. Return the remaining access lifetime in seconds. **Do not rotate the refresh
   token or extend the session.** Concurrent tabs may refresh independently.

```json
{"access_token":"<new-jwt>","token_type":"Bearer","expires_in":900}
```

Missing, unknown, expired or revoked refresh token → `401`. Clear an invalid
cookie using its original path and `Max-Age=0`.

## 1.5 Publish and rotate JWKS

All Gateway replicas share the active private key. Use Git-ignored PEM files
locally and Docker Secrets in Swarm. Only public keys appear in the JWKS:

```json
{"keys":[{"kty":"RSA","kid":"blinkut-key-01","use":"sig","alg":"RS256","n":"<modulus>","e":"AQAB"}]}
```

- Services load the trusted Gateway JWKS on startup and refresh in memory every
  5 minutes. On unknown `kid`, coalesce and rate-limit refreshes. Reject tokens
  whose key remains unknown. Never fetch a URL supplied by a JWT.
- During a JWKS outage, keep verifying known keys from the last good set.
  A service without usable keys cannot accept protected requests.
- **Manual rotation:** publish A+B while signing with A. Wait for verifiers to
  load B, then switch all signers to B. Remove A only after the last A-signed
  token has expired, including clock skew. Sessions remain valid.

## 1.6 Authenticate and authorize requests

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Redis
    participant S as Inventory or Checkout
    C->>G: Protected request with Bearer JWT
    G->>G: Verify signature and claims
    G->>R: EXISTS auth:revoked:{sid}
    alt Revoked or revocation state unavailable
        G-->>C: 401 revoked or 503 unavailable
    else Active
        G->>S: Forward original Bearer JWT
        S->>S: Verify locally and check resource ownership
        S-->>G: Result
        G-->>C: Response
    end
```

**Gateway order:** correlation ID and tracing → route-specific checks below →
bounded capacity and dependency breaker for proxied calls → one downstream
attempt. No blanket IP limit. [Flow 07](07-gateway-and-resilience.md) defines
limits and flash-sale admission once the candidate store is known.

| Route class | Enforcement |
| --- | --- |
| Public catalog reads | IP bucket only; no user session or blacklist lookup. |
| OTP | Phone, IP and challenge controls in §§1.1–1.2. |
| Cart, reserve, checkout, order status | Gateway checks JWT, blacklist, then the bucket for `sub`. Order polling has its own bucket. Service verifies JWT again and scopes resources to `sub`. |
| `POST /api/eval/setup` | Evaluation mode only; no IP bucket. |
| Internal inventory commands, evaluation seeding and [recovery snapshots](06-rabbitmq-outbox-and-notifications.md#612-recovery-after-stream-history-expires) | Private network, caller-specific service credentials and an allowlist per operation. A customer JWT alone is insufficient. |
| `POST /api/payments/webhook` | Gateway checks body size, media type, signature format and timestamp without JWT, IP limits or Redis. Checkout verifies HMAC-SHA256 over the timestamp and original raw body. |

Pin RS256, validate signature, issuer, audience, expiry and required identity
claims. Strip client-supplied identity headers. Only the Gateway is publicly
reachable; internal services do not repeat the Redis check.

## 1.7 Revoke sessions

`logout` targets the authenticated `sid` and `sub`. `logout-all` targets all
unexpired sessions for `sub`. Neither accepts a client-supplied target user.

1. In PostgreSQL, lock the target sessions, set `revoked_at` and collect their
   IDs. Serialize session creation and logout-all on the user row. Refresh and
   logout must lock the same session before changing it.
2. Blacklist each `sid` in Redis for **15 minutes plus allowed clock skew**.
   Pipeline logout-all writes and check every result. This covers all access
   tokens issued for each session, including concurrent refreshes.
3. Clear the refresh cookie and return `204` only after both stores succeed.
   Subsequent requests are denied immediately. Already admitted requests may finish.

PostgreSQL is authoritative. If Redis writes fail after commit, return `503`,
retry from persisted revocations and never undo the database revocation.
Protect blacklist entries from eviction. After Redis state loss, rebuild all
still-relevant entries from PostgreSQL before admitting protected traffic.
An unavailable or untrusted blacklist is **not** an empty blacklist.

## 1.8 Evaluation setup

Register this route only when `EVAL_ENABLED=true`; otherwise return `404`.
Preserve the evaluator's exact request and response keys.

```http
POST /api/eval/setup
Content-Type: application/json

{"store_id":"store_1","product_id":"product_1","stock":100,"users":2}
```

```json
{"users":[{"id":"<uuid-1>","token":"<jwt-1>"},{"id":"<uuid-2>","token":"<jwt-2>"}]}
```

1. Validate IDs, nonnegative integer stock and a positive integer user count.
2. Follow [Flow 03's evaluation setup](03-catalog-and-cqrs.md#320-evaluation-setup).
   Catalog ensures store and product metadata exist. Inventory synchronously
   initializes the pricing projection and seeds stock via authenticated internal
   HTTP. Never write either schema from the Gateway. Stop on seed failure.
3. Bulk-insert synthetic users and sessions in one auth transaction. Mark
   `is_evaluation=true`, omit phones and refresh credentials, and expire each
   session with its access token.
4. Return exactly the requested number of `{id, token}` pairs after commit.
   Bypass OTP only. Use normal signing keys, claims, revocation and reservation limits.

Seeding and user creation are separate commits. A retry must set the requested
stock, not add another batch. Cleanup targets only expired evaluation sessions
and synthetic users with no remaining sessions.

## Storage and integration

### PostgreSQL — Gateway owned

Use a separate Gateway Goose migration history and sqlc target with native
`pgx/v5`. No cross-service foreign keys.

| Table | Columns and constraints |
| --- | --- |
| `auth.users` | `id UUID PK`, `phone VARCHAR(16) UNIQUE`, `name VARCHAR(100) NULL`, `status TEXT`, `is_evaluation BOOLEAN DEFAULT FALSE`, `created_at`, `updated_at`, `last_login_at` |
| `auth.sessions` | `id UUID PK`, `user_id UUID FK → auth.users.id`, `refresh_token_hash BYTEA UNIQUE`, `user_agent TEXT`, `ip_address INET`, `created_at`, `last_used_at`, `expires_at`, `revoked_at NULL` |

Use `TIMESTAMPTZ` for timestamps. Require phone and refresh digest for regular
logins; only the evaluation path may omit them. Index sessions by `user_id`
for logout-all, `expires_at` for cleanup and `revoked_at` for recovery.

### Redis

| Key | Value | Expiry |
| --- | --- | --- |
| `auth:otp:{challenge_id}` | Hash: normalized phone, OTP digest, failed attempts | 300 s |
| `auth:active:{phone_digest}` | Current challenge ID | 300 s |
| `auth:cooldown:{phone_digest}` | Resend guard | 30 s |
| `auth:limit:phone:{phone_digest}`, `auth:limit:ip:{ip}` | Request counters | 15 min |
| `auth:revoked:{sid}` | `1` | 900 s + clock skew |

Authentication decisions are synchronous. No RabbitMQ event is required to
accept a login or enforce logout. Record correlated outcomes in SigNoz without
logging OTPs, cookies, bearer tokens, signing keys or phone numbers.

## Acceptance checks

| Scenario | Expected result |
| --- | --- |
| Guest browses, then reserves without a token | Catalog available; reservation `401` |
| Resend, expiry, wrong attempts, request flood | Old codes fail; limits return `429` with `Retry-After` in seconds and `X-RateLimit-Limit`, `-Remaining`, `-Reset` headers |
| Two verifications race for one challenge | One session at most; only one user per normalized phone |
| Two tabs refresh the same cookie | Both can succeed; distinct `jti`, same `sid`, unchanged absolute expiry |
| Logout races refresh | Once logout returns `204`, every JWT for that `sid` fails and refresh returns `401` |
| Two devices, logout vs. logout-all | Current logout preserves the other device; logout-all revokes both |
| Forged identity header, wrong audience, tampered JWT or unknown key | No identity override; invalid tokens return `401` |
| Valid JWT accesses another user's order | Denied by the owning service |
| Manual key rotation | Both keys verify during overlap; new tokens use B |
| Redis outage or cold recovery | Protected requests return `503` until safe; guest reads bypass session checks |
| Evaluation disabled, then enabled | `404` when disabled; otherwise exact seeded stock and requested number of persisted, usable identities |

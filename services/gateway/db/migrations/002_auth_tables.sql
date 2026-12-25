-- +goose Up
CREATE TABLE auth.users (
    id UUID PRIMARY KEY,
    phone VARCHAR(16) UNIQUE,
    name VARCHAR(100),
    status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DISABLED')),
    is_evaluation BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_login_at TIMESTAMPTZ,
    CHECK (is_evaluation OR phone IS NOT NULL)
);

CREATE TABLE auth.sessions (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES auth.users(id),
    refresh_token_hash BYTEA UNIQUE,
    user_agent TEXT,
    ip_address INET,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ
);

CREATE INDEX idx_auth_sessions_user_id ON auth.sessions (user_id);
CREATE INDEX idx_auth_sessions_expires_at ON auth.sessions (expires_at);
CREATE INDEX idx_auth_sessions_revoked_at ON auth.sessions (revoked_at) WHERE revoked_at IS NOT NULL;
CREATE INDEX idx_auth_users_is_evaluation ON auth.users (id) WHERE is_evaluation = TRUE;

-- +goose Down
DROP TABLE auth.sessions;
DROP TABLE auth.users;

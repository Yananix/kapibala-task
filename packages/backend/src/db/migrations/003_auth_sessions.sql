CREATE TABLE IF NOT EXISTS auth_sessions (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_user_id ON auth_sessions(user_id);

CREATE TABLE IF NOT EXISTS refresh_tokens (
  id TEXT PRIMARY KEY,
  session_id TEXT NOT NULL REFERENCES auth_sessions(id) ON DELETE CASCADE,
  token_hash TEXT NOT NULL UNIQUE,
  expires_at TIMESTAMPTZ NOT NULL,
  used_at TIMESTAMPTZ,
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_refresh_tokens_session_id ON refresh_tokens(session_id);

INSERT INTO users (id, username, password_hash, role)
VALUES
  (
    'user-admin',
    'admin',
    'scrypt$0102030405060708090a0b0c0d0e0f10$2e0248ca357d90532dde0ed18a2ad4665898d20bae955334786fe6ba1ebce8a6',
    'admin'
  ),
  (
    'user-viewer',
    'viewer',
    'scrypt$1112131415161718191a1b1c1d1e1f20$6b66691288a55abdb557006649307e46a08555f63cd9c7343bfcc95f0eeb5426',
    'viewer'
  )
ON CONFLICT (username) DO NOTHING;

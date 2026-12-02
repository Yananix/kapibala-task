import { randomUUID } from 'node:crypto';
import type { UserRole } from '@kapibala/shared';
import type pg from 'pg';
import { withTransaction } from '../db/pool.js';
import { Errors } from '../errors.js';
import {
  ACCESS_TOKEN_TTL_SECONDS,
  REFRESH_TOKEN_TTL_SECONDS,
  generateOpaqueToken,
  hashToken,
  signAccessToken,
  verifyAccessToken,
  verifyPassword,
} from './crypto.js';

export interface AuthUser {
  userId: string;
  username: string;
  role: UserRole;
  sessionId: string;
  jti: string;
  expMs: number;
}

export interface LoginResult {
  accessToken: string;
  refreshToken: string;
  user: {
    id: string;
    username: string;
    role: UserRole;
  };
}

export interface RefreshResult {
  accessToken: string;
  refreshToken: string;
}

interface UserRow {
  id: string;
  username: string;
  password_hash: string;
  role: UserRole;
}

interface RefreshTokenJoinRow {
  id: string;
  session_id: string;
  expires_at: Date;
  used_at: Date | null;
  token_revoked_at: Date | null;
  session_revoked_at: Date | null;
  user_id: string;
  username: string;
  role: UserRole;
}

export class AuthService {
  private readonly pool: pg.Pool;
  private readonly jwtSecret: string;
  private readonly accessTokenTtlSeconds: number;
  private readonly refreshTokenTtlSeconds: number;
  private readonly sessionRevokedListeners = new Set<(sessionId: string) => void>();

  constructor(options: {
    pool: pg.Pool;
    jwtSecret: string;
    accessTokenTtlSeconds?: number;
    refreshTokenTtlSeconds?: number;
  }) {
    this.pool = options.pool;
    this.jwtSecret = options.jwtSecret;
    this.accessTokenTtlSeconds = options.accessTokenTtlSeconds ?? ACCESS_TOKEN_TTL_SECONDS;
    this.refreshTokenTtlSeconds = options.refreshTokenTtlSeconds ?? REFRESH_TOKEN_TTL_SECONDS;
  }

  onSessionRevoked(listener: (sessionId: string) => void): () => void {
    this.sessionRevokedListeners.add(listener);
    return () => {
      this.sessionRevokedListeners.delete(listener);
    };
  }

  private emitSessionRevoked(sessionId: string): void {
    for (const listener of this.sessionRevokedListeners) {
      try {
        listener(sessionId);
      } catch {
        // Isolate listener failures
      }
    }
  }

  async login(username: string, password: string): Promise<LoginResult> {
    const userRes = await this.pool.query<UserRow>(
      'SELECT id, username, password_hash, role FROM users WHERE username = $1',
      [username],
    );
    const user = userRes.rows[0];
    if (!user || !verifyPassword(password, user.password_hash)) {
      throw Errors.unauthorized('Invalid username or password');
    }

    const sessionId = randomUUID();
    const rawRefreshToken = generateOpaqueToken();
    const tokenHash = hashToken(rawRefreshToken);
    const expiresAt = new Date(Date.now() + this.refreshTokenTtlSeconds * 1000);

    await withTransaction(this.pool, async (client) => {
      await client.query(
        'INSERT INTO auth_sessions (id, user_id) VALUES ($1, $2)',
        [sessionId, user.id],
      );
      await client.query(
        `INSERT INTO refresh_tokens (id, session_id, token_hash, expires_at)
         VALUES ($1, $2, $3, $4)`,
        [randomUUID(), sessionId, tokenHash, expiresAt.toISOString()],
      );
    });

    const accessToken = signAccessToken(
      { sub: user.id, username: user.username, role: user.role, sid: sessionId },
      this.jwtSecret,
      this.accessTokenTtlSeconds,
    );

    return {
      accessToken,
      refreshToken: rawRefreshToken,
      user: {
        id: user.id,
        username: user.username,
        role: user.role,
      },
    };
  }

  async refresh(rawRefreshToken: string): Promise<RefreshResult> {
    if (!rawRefreshToken) {
      throw Errors.unauthorized('Missing refresh token');
    }
    const tokenHash = hashToken(rawRefreshToken);

    const outcome = await withTransaction<
      | { ok: true; accessToken: string; refreshToken: string }
      | { ok: false; message: string; revokedSessionId?: string }
    >(this.pool, async (client) => {
      const res = await client.query<RefreshTokenJoinRow>(
        `SELECT
           rt.id,
           rt.session_id,
           rt.expires_at,
           rt.used_at,
           rt.revoked_at AS token_revoked_at,
           s.revoked_at AS session_revoked_at,
           u.id AS user_id,
           u.username,
           u.role
         FROM refresh_tokens rt
         JOIN auth_sessions s ON s.id = rt.session_id
         JOIN users u ON u.id = s.user_id
         WHERE rt.token_hash = $1
         FOR UPDATE OF rt, s`,
        [tokenHash],
      );

      const row = res.rows[0];
      if (!row) {
        return { ok: false, message: 'Invalid refresh token' };
      }

      // Reuse detection: an already-rotated refresh token was presented again.
      // Revoke the entire session (invalidating all refresh tokens AND active access tokens).
      if (row.used_at !== null) {
        await client.query(
          'UPDATE auth_sessions SET revoked_at = COALESCE(revoked_at, NOW()), updated_at = NOW() WHERE id = $1',
          [row.session_id],
        );
        await client.query(
          'UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, NOW()) WHERE session_id = $1',
          [row.session_id],
        );
        return {
          ok: false,
          message: 'Refresh token reuse detected; session revoked',
          revokedSessionId: row.session_id,
        };
      }

      if (row.session_revoked_at !== null || row.token_revoked_at !== null) {
        return { ok: false, message: 'Session has been revoked' };
      }

      if (row.expires_at.getTime() <= Date.now()) {
        return { ok: false, message: 'Refresh token expired' };
      }

      const nextRawToken = generateOpaqueToken();
      const nextTokenHash = hashToken(nextRawToken);
      const nextExpiresAt = new Date(Date.now() + this.refreshTokenTtlSeconds * 1000);

      await client.query('UPDATE refresh_tokens SET used_at = NOW() WHERE id = $1', [row.id]);
      await client.query(
        `INSERT INTO refresh_tokens (id, session_id, token_hash, expires_at)
         VALUES ($1, $2, $3, $4)`,
        [randomUUID(), row.session_id, nextTokenHash, nextExpiresAt.toISOString()],
      );
      await client.query('UPDATE auth_sessions SET updated_at = NOW() WHERE id = $1', [row.session_id]);

      const accessToken = signAccessToken(
        { sub: row.user_id, username: row.username, role: row.role, sid: row.session_id },
        this.jwtSecret,
        this.accessTokenTtlSeconds,
      );

      return { ok: true, accessToken, refreshToken: nextRawToken };
    });

    if (!outcome.ok) {
      if (outcome.revokedSessionId) {
        this.emitSessionRevoked(outcome.revokedSessionId);
      }
      throw Errors.unauthorized(outcome.message);
    }

    return {
      accessToken: outcome.accessToken,
      refreshToken: outcome.refreshToken,
    };
  }

  async logout(sessionId: string): Promise<void> {
    await withTransaction(this.pool, async (client) => {
      await client.query(
        'UPDATE auth_sessions SET revoked_at = COALESCE(revoked_at, NOW()), updated_at = NOW() WHERE id = $1',
        [sessionId],
      );
      await client.query(
        'UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, NOW()) WHERE session_id = $1',
        [sessionId],
      );
    });
    this.emitSessionRevoked(sessionId);
  }

  async verifyAccessTokenActive(token: string): Promise<AuthUser> {
    const payload = verifyAccessToken(token, this.jwtSecret);
    if (!payload) {
      throw Errors.unauthorized('Invalid or expired access token');
    }

    const res = await this.pool.query<{ revoked_at: Date | null }>(
      'SELECT revoked_at FROM auth_sessions WHERE id = $1 AND user_id = $2',
      [payload.sid, payload.sub],
    );
    const session = res.rows[0];
    if (!session || session.revoked_at !== null) {
      throw Errors.unauthorized('Session is no longer active');
    }

    return {
      userId: payload.sub,
      username: payload.username,
      role: payload.role,
      sessionId: payload.sid,
      jti: payload.jti,
      expMs: payload.exp * 1000,
    };
  }
}

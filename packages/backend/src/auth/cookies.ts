import { REFRESH_TOKEN_TTL_SECONDS } from './crypto.js';

export const REFRESH_COOKIE_NAME = 'refresh_token';

export function parseCookies(cookieHeader: string | undefined): Record<string, string> {
  if (!cookieHeader) {
    return {};
  }
  const result: Record<string, string> = {};
  for (const part of cookieHeader.split(';')) {
    const idx = part.indexOf('=');
    if (idx <= 0) {
      continue;
    }
    const name = part.slice(0, idx).trim();
    const value = part.slice(idx + 1).trim();
    if (name) {
      try {
        result[name] = decodeURIComponent(value);
      } catch {
        result[name] = value;
      }
    }
  }
  return result;
}

export function buildRefreshCookie(token: string, options?: { secure?: boolean }): string {
  const parts = [
    `${REFRESH_COOKIE_NAME}=${encodeURIComponent(token)}`,
    'HttpOnly',
    'SameSite=Lax',
    'Path=/api/auth',
    `Max-Age=${REFRESH_TOKEN_TTL_SECONDS}`,
  ];
  if (options?.secure) {
    parts.push('Secure');
  }
  return parts.join('; ');
}

export function buildClearRefreshCookie(options?: { secure?: boolean }): string {
  const parts = [
    `${REFRESH_COOKIE_NAME}=`,
    'HttpOnly',
    'SameSite=Lax',
    'Path=/api/auth',
    'Max-Age=0',
  ];
  if (options?.secure) {
    parts.push('Secure');
  }
  return parts.join('; ');
}

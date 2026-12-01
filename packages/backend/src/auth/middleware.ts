import type { FastifyRequest, preHandlerHookHandler } from 'fastify';
import { Errors } from '../errors.js';
import type { AuthService, AuthUser } from './auth-service.js';

declare module 'fastify' {
  interface FastifyRequest {
    authUser?: AuthUser;
  }
}

function extractBearerToken(request: FastifyRequest): string | null {
  const header = request.headers.authorization;
  if (!header) {
    return null;
  }
  const match = /^Bearer\s+(.+)$/i.exec(header.trim());
  return match ? match[1].trim() : null;
}

export function createRequireAuth(authService: AuthService): preHandlerHookHandler {
  return async (request) => {
    const token = extractBearerToken(request);
    if (!token) {
      throw Errors.unauthorized('Missing Bearer access token');
    }
    request.authUser = await authService.verifyAccessTokenActive(token);
  };
}

export const requireAdmin: preHandlerHookHandler = async (request) => {
  if (!request.authUser) {
    throw Errors.unauthorized('Authentication required');
  }
  if (request.authUser.role !== 'admin') {
    throw Errors.forbidden('Admin role required for write operations');
  }
};

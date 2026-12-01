import type { FastifyInstance, preHandlerHookHandler } from 'fastify';
import { z } from 'zod';
import type { AuthService } from '../auth/auth-service.js';
import {
  REFRESH_COOKIE_NAME,
  buildClearRefreshCookie,
  buildRefreshCookie,
  parseCookies,
} from '../auth/cookies.js';

const LoginBodySchema = z.object({
  username: z.string().min(1),
  password: z.string().min(1),
});

export function registerAuthRoutes(
  app: FastifyInstance,
  authService: AuthService,
  requireAuth: preHandlerHookHandler,
): void {
  const isCookieSecure = process.env.COOKIE_SECURE === 'true';

  app.post('/api/auth/login', async (request, reply) => {
    const { username, password } = LoginBodySchema.parse(request.body);
    const result = await authService.login(username, password);

    reply.header('Set-Cookie', buildRefreshCookie(result.refreshToken, { secure: isCookieSecure }));
    return reply.status(200).send({
      accessToken: result.accessToken,
      user: result.user,
    });
  });

  app.post('/api/auth/refresh', async (request, reply) => {
    const cookies = parseCookies(request.headers.cookie);
    const rawRefreshToken = cookies[REFRESH_COOKIE_NAME] ?? '';

    try {
      const result = await authService.refresh(rawRefreshToken);
      reply.header('Set-Cookie', buildRefreshCookie(result.refreshToken, { secure: isCookieSecure }));
      return reply.status(200).send({
        accessToken: result.accessToken,
      });
    } catch (err) {
      reply.header('Set-Cookie', buildClearRefreshCookie({ secure: isCookieSecure }));
      throw err;
    }
  });

  app.post('/api/auth/logout', { preHandler: [requireAuth] }, async (request, reply) => {
    await authService.logout(request.authUser!.sessionId);
    reply.header('Set-Cookie', buildClearRefreshCookie({ secure: isCookieSecure }));
    return reply.status(200).send({ ok: true });
  });

  app.get('/api/auth/me', { preHandler: [requireAuth] }, async (request) => {
    const user = request.authUser!;
    return {
      id: user.userId,
      username: user.username,
      role: user.role,
    };
  });
}

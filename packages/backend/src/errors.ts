import type { ApiErrorBody } from '@kapibala/shared';
import type { FastifyError, FastifyInstance } from 'fastify';
import { ZodError } from 'zod';

export class AppError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly details?: Record<string, unknown>;

  constructor(
    statusCode: number,
    code: string,
    message: string,
    details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = 'AppError';
    this.statusCode = statusCode;
    this.code = code;
    this.details = details;
  }
}

export class SchemaOutdatedError extends Error {
  readonly currentVersion: number;
  readonly expectedVersion: number;

  constructor(currentVersion: number, expectedVersion: number) {
    super(
      `Database schema version (${currentVersion}) lags behind expected version (${expectedVersion}). Run database migrations before starting the server.`,
    );
    this.name = 'SchemaOutdatedError';
    this.currentVersion = currentVersion;
    this.expectedVersion = expectedVersion;
  }
}

export const Errors = {
  unauthorized(message = 'Authentication required', details?: Record<string, unknown>): AppError {
    return new AppError(401, 'UNAUTHORIZED', message, details);
  },
  forbidden(message = 'Insufficient permissions', details?: Record<string, unknown>): AppError {
    return new AppError(403, 'FORBIDDEN', message, details);
  },
  validation(message = 'Invalid request payload', details?: Record<string, unknown>): AppError {
    return new AppError(400, 'VALIDATION_ERROR', message, details);
  },
  notFound(code = 'NOT_FOUND', message = 'Resource not found', details?: Record<string, unknown>): AppError {
    return new AppError(404, code, message, details);
  },
  conflict(code: string, message: string, details?: Record<string, unknown>): AppError {
    return new AppError(409, code, message, details);
  },
  unprocessable(code: string, message: string, details?: Record<string, unknown>): AppError {
    return new AppError(422, code, message, details);
  },
};

function normalizeStatusCode(statusCode: number | undefined): number {
  return statusCode && statusCode >= 400 && statusCode < 600 ? statusCode : 500;
}

export function registerErrorHandlers(app: FastifyInstance): void {
  app.setNotFoundHandler((request, reply) => {
    const body: ApiErrorBody = {
      error: {
        code: 'NOT_FOUND',
        message: `Route ${request.method} ${request.url} not found`,
        requestId: request.id,
      },
    };
    return reply.status(404).send(body);
  });

  app.setErrorHandler((error: FastifyError | AppError | ZodError | Error, request, reply) => {
    if (error instanceof AppError) {
      const code =
        error.statusCode === 401
          ? 'UNAUTHORIZED'
          : error.statusCode === 403
            ? 'FORBIDDEN'
            : error.code;
      const body: ApiErrorBody = {
        error: {
          ...error.details,
          code,
          message: error.message,
          requestId: request.id,
        },
      };
      return reply.status(error.statusCode).send(body);
    }

    if (error instanceof ZodError) {
      const body: ApiErrorBody = {
        error: {
          code: 'VALIDATION_ERROR',
          message: 'Request validation failed',
          requestId: request.id,
          issues: error.issues,
        },
      };
      return reply.status(400).send(body);
    }

    const fastifyErr = error as FastifyError;
    const statusCode = normalizeStatusCode(fastifyErr.statusCode);
    const code =
      statusCode === 401
        ? 'UNAUTHORIZED'
        : statusCode === 403
          ? 'FORBIDDEN'
          : statusCode === 400
            ? 'VALIDATION_ERROR'
            : fastifyErr.code ?? 'INTERNAL_SERVER_ERROR';

    if (statusCode >= 500) {
      request.log.error(error, 'Unhandled server error');
    }

    const body: ApiErrorBody = {
      error: {
        code,
        message: statusCode >= 500 ? 'Internal server error' : error.message,
        requestId: request.id,
      },
    };
    return reply.status(statusCode).send(body);
  });
}

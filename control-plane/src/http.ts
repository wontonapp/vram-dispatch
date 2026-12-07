import type { FastifyReply, FastifyRequest } from 'fastify'
import type { z } from 'zod'

export class HttpError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly retryAfterSec?: number,
  ) {
    super(message)
  }
}

export function sendError(reply: FastifyReply, error: unknown): void {
  if (error instanceof HttpError) {
    if (error.retryAfterSec !== undefined) reply.header('retry-after', String(error.retryAfterSec))
    reply.status(error.status).send({
      error: {
        code: error.code,
        message: error.message,
        ...(error.retryAfterSec === undefined ? {} : { retryAfterSec: error.retryAfterSec }),
      },
    })
    return
  }
  reply.request.log.error(error)
  if (!reply.sent) reply.status(500).send({ error: { code: 'internal', message: '控制面内部错误' } })
}

/** Wraps an async handler so thrown HttpErrors reach the error handler. */
export function route<T extends FastifyRequest>(
  handler: (request: T, reply: FastifyReply) => Promise<unknown>,
): (request: T, reply: FastifyReply) => Promise<unknown> {
  return async (request, reply) => {
    try {
      // Returning the reply matters for streams: without it Fastify ends the
      // response as soon as the async handler resolves.
      return await handler(request, reply)
    } catch (error) {
      sendError(reply, error)
    }
  }
}

export function parse<S extends z.ZodTypeAny>(schema: S, value: unknown): z.output<S> {
  const result = schema.safeParse(value)
  if (!result.success) {
    const issue = result.error.issues[0]
    const where = issue?.path.length ? `${issue.path.join('.')}：` : ''
    throw new HttpError(422, 'invalid_request', `${where}${issue?.message ?? '字段不合法'}`)
  }
  return result.data
}

/** Reads an unauthenticated user id, rejecting a conflicting pair. */
export function userIdOf(headerValue: string | string[] | undefined, bodyValue: string | undefined): string {
  const header = Array.isArray(headerValue) ? headerValue[0] : headerValue
  if (header && bodyValue && header !== bodyValue) {
    throw new HttpError(422, 'invalid_request', 'X-On-Behalf-Of 和请求体 userId 不一致')
  }
  const userId = header ?? bodyValue
  if (!userId) throw new HttpError(422, 'invalid_request', '缺用户 id：发 X-On-Behalf-Of 或 userId')
  if (!/^[\w.@:-]{1,128}$/.test(userId)) throw new HttpError(422, 'invalid_request', '用户 id 只能是字母数字和 _ . @ : -')
  return userId
}

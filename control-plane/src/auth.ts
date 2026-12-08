import { createHash, timingSafeEqual } from 'node:crypto'
import type { FastifyReply, FastifyRequest } from 'fastify'
import type { Db } from './db.js'
import { HttpError } from './http.js'
import type { Config } from './config.js'

/** Hashes both sides so length and content timing do not leak. */
function sameToken(given: string | undefined, expected: string): boolean {
  if (!given) return false
  const a = createHash('sha256').update(given).digest()
  const b = createHash('sha256').update(expected).digest()
  return timingSafeEqual(a, b)
}

function sameHash(given: string, expectedHash: string): boolean {
  const digest = createHash('sha256').update(given).digest()
  const expected = Buffer.from(expectedHash, 'hex')
  return expected.length === digest.length && timingSafeEqual(digest, expected)
}

export function bearer(request: FastifyRequest): string | undefined {
  const header = request.headers.authorization
  if (!header?.startsWith('Bearer ')) return undefined
  return header.slice(7)
}

export function requireApi(config: Config) {
  return async (request: FastifyRequest, reply: FastifyReply): Promise<void> => {
    if (!sameToken(bearer(request), config.apiToken)) {
      reply.header('www-authenticate', 'Bearer')
      throw new HttpError(401, 'unauthorized', 'API 令牌缺失或不对')
    }
  }
}

/** Registration uses the shared bootstrap token. */
export function requireWorker(config: Config) {
  return async (request: FastifyRequest, _reply: FastifyReply): Promise<void> => {
    const header = request.headers['x-worker-token']
    const token = Array.isArray(header) ? header[0] : header
    if (!sameToken(token, config.workerToken)) throw new HttpError(401, 'unauthorized', 'Worker 令牌缺失或不对')
  }
}

/** Everything else must present the session token issued to that worker id. */
export function requireWorkerSession(db: Db) {
  return async (request: FastifyRequest, _reply: FastifyReply): Promise<void> => {
    const idHeader = request.headers['x-worker-id']
    const id = Array.isArray(idHeader) ? idHeader[0] : idHeader
    const header = request.headers['x-worker-token']
    const token = Array.isArray(header) ? header[0] : header
    if (!id || !token) throw new HttpError(401, 'unauthorized', 'Worker 会话令牌或 id 缺失')
    const row = db.prepare('SELECT session_hash FROM workers WHERE id = ?').get(id) as unknown as
      | { session_hash: string | null }
      | undefined
    if (!row?.session_hash || !sameHash(token, row.session_hash)) {
      throw new HttpError(401, 'unauthorized', 'Worker 会话令牌不对')
    }
    const { id: pathId } = (request.params ?? {}) as { id?: string }
    if (pathId && pathId !== id) throw new HttpError(403, 'forbidden', '会话令牌和路径里的 worker id 不是同一台')
  }
}

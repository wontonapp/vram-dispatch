import type { FastifyInstance } from 'fastify'
import type { Config } from '../config.js'
import type { Db } from '../db.js'
import type { EventHub } from '../events.js'
import { jobSnapshot } from '../events.js'
import { HttpError, route } from '../http.js'
import type { JobService } from '../jobs.js'
import type { LocalArtifactStore } from '../storage.js'
import { isTerminal, type ArtifactRow, type JobRow } from '../types.js'
import { requireApi } from '../auth.js'

/** The API token is shared; the user header scopes it to one owner. */
function ownedJob(request: { headers: Record<string, string | string[] | undefined> }, job: JobRow): JobRow {
  const header = request.headers['x-on-behalf-of']
  const userId = Array.isArray(header) ? header[0] : header
  if (!userId || userId !== job.user_id) throw new HttpError(403, 'forbidden', '这个任务不属于该用户')
  return job
}

function jobOf(db: Db, id: string): JobRow {
  const row = db.prepare('SELECT * FROM jobs WHERE id = ?').get(id) as unknown as JobRow | undefined
  if (!row) throw new HttpError(404, 'not_found', '没有这个任务')
  return row
}

function parseRange(header: string | undefined, size: number): { start: number; end: number } | null {
  if (!header) return null
  const match = /^bytes=(\d*)-(\d*)$/.exec(header)
  if (!match) throw new HttpError(416, 'invalid_range', 'Range 只支持 bytes=start-end')
  const [, rawStart, rawEnd] = match
  let start = rawStart === '' ? size - Number(rawEnd) : Number(rawStart)
  let end = rawStart === '' || rawEnd === '' ? size - 1 : Number(rawEnd)
  if (start < 0) start = 0
  if (end >= size) end = size - 1
  if (start > end || start >= size) throw new HttpError(416, 'invalid_range', 'Range 超出文件')
  return { start, end }
}

export function clientRoutes(
  app: FastifyInstance,
  deps: { config: Config; db: Db; hub: EventHub; jobs: JobService; store: LocalArtifactStore; now: () => number },
): void {
  const auth = { preHandler: requireApi(deps.config) }

  app.post(
    '/v1/jobs',
    auth,
    route(async (request, reply) => {
      const header = request.headers['x-on-behalf-of']
      const result = await deps.jobs.create(request.body, Array.isArray(header) ? header[0] : header)
      const job = result.job
      reply.status(202).send({
        jobId: job.id,
        status: job.status,
        queuePosition: deps.jobs.queuePosition(job.id),
        estimatedWaitSec: deps.jobs.estimateWaitSec(job),
        createdAt: job.created_at,
        ...(result.created ? {} : { duplicate: true }),
      })
    }),
  )

  app.get(
    '/v1/jobs/:id',
    auth,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      const job = ownedJob(request, jobOf(deps.db, id))
      reply.send(deps.jobs.view(job))
    }),
  )

  app.get(
    '/v1/jobs/:id/status',
    auth,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      const job = ownedJob(request, jobOf(deps.db, id))
      reply.send({
        id: job.id,
        status: job.status,
        progress: { stage: job.progress_stage, progress: job.progress, etaSec: job.eta_sec },
        queuePosition: job.status === 'queued' ? deps.jobs.queuePosition(job.id) : null,
        createdAt: job.created_at,
        finishedAt: job.finished_at,
        error: job.error_code ? { code: job.error_code, message: job.error_message } : null,
      })
    }),
  )

  app.post(
    '/v1/jobs/:id/cancel',
    auth,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      const job = deps.jobs.cancel(ownedJob(request, jobOf(deps.db, id)).id)
      reply.status(job.status === 'cancelled' ? 200 : 202).send({ id: job.id, status: job.status })
    }),
  )

  app.get(
    '/v1/jobs/:id/artifacts/:name',
    auth,
    route(async (request, reply) => {
      const { id, name } = request.params as unknown as { id: string; name: string }
      const job = ownedJob(request, jobOf(deps.db, id))
      const artifact = deps.db.prepare('SELECT * FROM artifacts WHERE job_id = ? AND name = ?').get(id, name) as
        | ArtifactRow
        | undefined
      if (!artifact) throw new HttpError(404, 'not_found', '没有这个产物')
      const { file, stats } = await deps.store.open(id, name, new Date(job.created_at * 1000))
      if (!stats) throw new HttpError(404, 'not_found', '产物文件不在了')
      const range = parseRange(request.headers.range, stats.size)
      reply
        .header('accept-ranges', 'bytes')
        .header('etag', `"${artifact.sha256}"`)
        .header('content-type', artifact.mime)
        .header('x-content-type-options', 'nosniff')
        .header('cache-control', 'private, max-age=3600')
      const activeType = /^(?:text\/html|image\/svg\+xml|application\/xhtml\+xml)/i.test(artifact.mime)
      if (activeType) reply.header('content-disposition', 'attachment')
      if (range) {
        reply.status(206).header('content-range', `bytes ${range.start}-${range.end}/${stats.size}`)
        return reply.send(deps.store.stream(file, range.start, range.end))
      } else {
        reply.header('content-length', String(stats.size))
        return reply.send(deps.store.stream(file))
      }
    }),
  )

  app.get(
    '/v1/jobs/:id/events',
    auth,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      const job = ownedJob(request, jobOf(deps.db, id))
      reply.hijack()
      reply.raw.writeHead(200, {
        'content-type': 'text/event-stream',
        'cache-control': 'no-cache, no-transform',
        connection: 'keep-alive',
        'x-accel-buffering': 'no',
      })
      let closed = false
      const ping = setInterval(() => sink.write(': ping\n\n'), 15_000)
      const finish = () => {
        if (closed) return
        closed = true
        clearInterval(ping)
        unsubscribe()
        reply.raw.end()
      }
      const sink = {
        write: (chunk: string) => {
          if (!closed) reply.raw.write(chunk)
          return true
        },
        close: finish,
      }
      const lastId = Number(request.headers['last-event-id'] ?? 0) || 0
      reply.raw.write(`id: 0\nevent: snapshot\ndata: ${JSON.stringify({ job: deps.jobs.view(job), snapshot: jobSnapshot(job) })}\n\n`)
      const high = deps.hub.replay(id, lastId, sink)
      const unsubscribe = deps.hub.subscribeJob(id, sink)
      if (isTerminal(job.status)) {
        finish()
        return
      }
      reply.raw.on('close', () => {
        closed = true
        clearInterval(ping)
        unsubscribe()
      })
      // Events newer than the replay may arrive between replay and subscribe;
      // the stored id lets a reconnecting client tell where it stopped.
      if (high > lastId) sink.write(`: replayed ${high}\n\n`)
    }),
  )

}

import type { FastifyInstance } from 'fastify'
import type { Readable } from 'node:stream'
import { z } from 'zod'
import { requireWorker, requireWorkerSession } from '../auth.js'
import type { Config } from '../config.js'
import type { Db } from '../db.js'
import type { EventHub } from '../events.js'
import { HttpError, parse, route } from '../http.js'
import type { JobService } from '../jobs.js'
import type { Scheduler } from '../scheduler.js'
import type { LocalArtifactStore } from '../storage.js'
import type { JobRow } from '../types.js'
import type { WorkerService } from '../workers.js'

const leaseSchema = z.object({
  stage: z.enum(['loading_model', 'running', 'uploading']).default('running'),
  progress: z.coerce.number().min(0).max(1).default(0),
  step: z.number().int().min(0).nullable().optional(),
  totalSteps: z.number().int().min(0).nullable().optional(),
  etaSec: z.number().int().min(0).nullable().optional(),
  message: z.string().max(500).nullable().optional(),
  freeMib: z.number().int().min(0).optional(),
  externalUsedMib: z.number().int().min(0).optional(),
  loadedModels: z.array(z.string()).optional(),
})

const failSchema = z.object({
  code: z.string().min(1).max(64),
  retryable: z.boolean().default(false),
  message: z.string().max(2000).default(''),
})

function jobOf(db: Db, id: string): JobRow {
  const row = db.prepare('SELECT * FROM jobs WHERE id = ?').get(id) as unknown as JobRow | undefined
  if (!row) throw new HttpError(404, 'not_found', '没有这个任务')
  return row
}

export function workerRoutes(
  app: FastifyInstance,
  deps: {
    config: Config
    db: Db
    hub: EventHub
    jobs: JobService
    workers: WorkerService
    scheduler: Scheduler
    store: LocalArtifactStore
    now: () => number
  },
): void {
  const auth = { preHandler: requireWorker(deps.config) }
  const session = { preHandler: requireWorkerSession(deps.db) }


  app.post(
    '/internal/workers/register',
    auth,
    route(async (request, reply) => {
      reply.send(deps.workers.register(request.body))
    }),
  )

  app.post(
    '/internal/workers/:id/heartbeat',
    session,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      reply.send(deps.workers.heartbeat(id, request.body))
    }),
  )

  app.post(
    '/internal/workers/:id/poll',
    session,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      const result = await deps.workers.poll(id, request.body)
      if (result === null) reply.status(204).send()
      else reply.send(result)
    }),
  )

  app.post(
    '/internal/workers/:id/refresh',
    session,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      deps.workers.refresh(id, request.body)
      reply.send({ ok: true })
    }),
  )

  app.post(
    '/internal/workers/:id/unregister',
    session,
    route(async (request, reply) => {
      const { id } = request.params as unknown as { id: string }
      deps.workers.unregister(id)
      reply.send({ ok: true })
    }),
  )

  app.post(
    '/internal/jobs/:jobId/insufficient',
    session,
    route(async (request, reply) => {
      const { jobId } = request.params as unknown as { jobId: string }
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 workerId')
      deps.workers.insufficient(workerId, jobId, deps.now())
      reply.send({ status: 'queued' })
    }),
  )

  app.post(
    '/internal/jobs/:jobId/lease',
    session,
    route(async (request, reply) => {
      const { jobId } = request.params as unknown as { jobId: string }
      const body = parse(leaseSchema, request.body)
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 X-Worker-Id')
      const job = jobOf(deps.db, jobId)
      if (job.worker_id !== workerId || job.status === 'assigned') {
        reply.send({ cancel: true, unknown: true })
        return
      }
      // 终态之后 worker 还会发出最后一两个租约：别把已结束的任务改回 running。
      if (['succeeded', 'failed', 'cancelled'].includes(job.status)) {
        reply.send({ cancel: job.status !== 'succeeded' })
        return
      }
      const now = deps.now()
      const started = job.started_at ?? (body.stage === 'running' ? now : null)
      const status = body.stage === 'loading_model' ? 'loading_model' : body.stage
      deps.db
        .prepare(
          `UPDATE jobs SET lease_expires_at = ?, progress = ?, progress_stage = ?, step = ?, total_steps = ?, eta_sec = ?,
             message = ?, status = CASE WHEN status = 'cancelling' THEN status ELSE ? END,
             started_at = COALESCE(started_at, ?) WHERE id = ?`,
        )
        .run(now + deps.config.leaseTtlSec, body.progress, body.stage, body.step ?? null, body.totalSteps ?? null, body.etaSec ?? null, body.message ?? null, status, started, jobId)
      deps.hub.publish(jobId, 'progress', { stage: body.stage, progress: body.progress, step: body.step ?? null, totalSteps: body.totalSteps ?? null, etaSec: body.etaSec ?? null, message: body.message ?? null }, now)
      reply.send({ cancel: job.status === 'cancelling' || job.cancel_requested === 1, ...(job.status === 'cancelling' ? { reason: 'user' } : {}) })
    }),
  )

  app.put(
    '/internal/jobs/:jobId/artifacts/:name',
    { ...session, bodyLimit: deps.config.artifactMaxFileBytes },
    route(async (request, reply) => {
      const { jobId, name } = request.params as unknown as { jobId: string; name: string }
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 X-Worker-Id')
      const job = jobOf(deps.db, jobId)
      if (job.worker_id !== workerId) throw new HttpError(409, 'conflict', '任务已经不属于这个 worker')
      if (!['loading_model', 'running', 'uploading', 'cancelling'].includes(job.status)) {
        throw new HttpError(409, 'conflict', `任务状态 ${job.status} 不能收产物`)
      }
      const mime = (request.headers['x-artifact-mime'] as string | undefined) ?? 'application/octet-stream'
      const expected = request.headers['x-artifact-sha256'] as string | undefined
      const stored = await deps.store.save(
        jobId,
        name,
        request.body as Readable,
        new Date(job.created_at * 1000),
        expected,
      )
      deps.db
        .prepare(
          `INSERT INTO artifacts (job_id, name, mime, bytes, sha256, created_at) VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT (job_id, name) DO UPDATE SET mime = excluded.mime, bytes = excluded.bytes,
             sha256 = excluded.sha256, created_at = excluded.created_at`,
        )
        .run(jobId, name, mime, stored.bytes, stored.sha256, deps.now())
      if (job.status !== 'uploading' && job.status !== 'cancelling') {
        deps.db.prepare("UPDATE jobs SET status = 'uploading', progress_stage = 'uploading' WHERE id = ?").run(jobId)
      }
      reply.send({ name, bytes: stored.bytes, sha256: stored.sha256 })
    }),
  )

  app.post(
    '/internal/jobs/:jobId/complete',
    session,
    route(async (request, reply) => {
      const { jobId } = request.params as unknown as { jobId: string }
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 X-Worker-Id')
      const job = jobOf(deps.db, jobId)
      if (job.worker_id !== workerId) {
        reply.send({ status: job.status, ignored: true })
        return
      }
      reply.send(deps.jobs.complete(jobId, request.body))
    }),
  )

  app.post(
    '/internal/jobs/:jobId/fail',
    session,
    route(async (request, reply) => {
      const { jobId } = request.params as unknown as { jobId: string }
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 X-Worker-Id')
      const job = jobOf(deps.db, jobId)
      if (job.worker_id !== workerId) {
        reply.send({ status: job.status, ignored: true })
        return
      }
      const body = parse(failSchema, request.body)
      reply.send(deps.jobs.fail(jobId, body))
    }),
  )

  app.post(
    '/internal/jobs/:jobId/cancelled',
    session,
    route(async (request, reply) => {
      const { jobId } = request.params as unknown as { jobId: string }
      const workerId = request.headers['x-worker-id'] as string | undefined
      if (!workerId) throw new HttpError(422, 'invalid_request', '缺 X-Worker-Id')
      const job = jobOf(deps.db, jobId)
      if (job.worker_id !== workerId) {
        reply.send({ status: job.status, ignored: true })
        return
      }
      const reason = ((request.body as unknown as { reason?: string } | undefined)?.reason ?? 'user').slice(0, 500)
      reply.send(deps.jobs.markCancelled(jobId, reason))
    }),
  )

}

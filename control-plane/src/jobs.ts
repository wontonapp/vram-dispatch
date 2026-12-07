import type { FastifyBaseLogger } from 'fastify'
import { z } from 'zod'
import type { Config } from './config.js'
import type { Db } from './db.js'
import type { EventHub } from './events.js'
import { HttpError, parse, userIdOf } from './http.js'
import { jobId } from './ids.js'
import type { LocalArtifactStore } from './storage.js'
import {
  costFor,
  isActive,
  isTerminal,
  PRIORITY_WEIGHT,
  RETRYABLE_CODES,
  type ArtifactRow,
  type JobRow,
  type JobStatus,
  type JobView,
  type Priority,
} from './types.js'
import { assertPublicWebhook, fireWebhook } from './webhooks.js'

const createSchema = z.object({
  modelKey: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/, '模型名只能是小写字母数字和 . _ -'),
  userId: z.string().optional(),
  priority: z.enum(['high', 'normal', 'low']).default('normal'),
  kind: z.enum(['image', 'video', 'music', 'upscale']).default('image'),
  timeoutSec: z.coerce.number().int().min(10).max(3600).optional(),
  idempotencyKey: z.string().min(1).max(128).optional(),
  costUnits: z.coerce.number().int().min(1).max(100).optional(),
  webhookUrl: z.string().url().refine((url) => url.startsWith('http://') || url.startsWith('https://'), '只支持 http(s)').optional(),
  input: z.record(z.unknown()).default({}),
})

const MAX_INPUT_BYTES = 900 * 1024

export interface CreateJobResult {
  job: JobRow
  created: boolean
}

function startOfDay(now: number): number {
  const date = new Date(now * 1000)
  return Math.floor(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()) / 1000)
}

/** Queue, lookup and state transitions. Scheduling decisions live in scheduler/. */
export class JobService {
  constructor(
    readonly db: Db,
    readonly config: Config,
    readonly hub: EventHub,
    readonly store: LocalArtifactStore,
    readonly now: () => number,
    readonly log: FastifyBaseLogger,
  ) {}

  #row(id: string): JobRow {
    const row = this.db.prepare('SELECT * FROM jobs WHERE id = ?').get(id) as unknown as JobRow | undefined
    if (!row) throw new HttpError(404, 'not_found', '没有这个任务')
    return row
  }

  private activeCount(userId: string): number {
    const row = this.db
      .prepare(
        `SELECT COUNT(*) AS n FROM jobs WHERE user_id = ? AND status IN
         ('queued','assigned','loading_model','running','uploading','cancelling')`,
      )
      .get(userId) as unknown as { n: number }
    return row.n
  }

  private dailyCost(userId: string): number {
    const row = this.db
      .prepare(
        `SELECT COALESCE(SUM(cost_units), 0) AS n FROM jobs WHERE user_id = ? AND
         ((status = 'succeeded' AND finished_at >= ?) OR status IN ('queued','assigned','loading_model','running','uploading','cancelling'))`,
      )
      .get(userId, startOfDay(this.now())) as unknown as { n: number }
    return row.n
  }

  /** 1-based rank among queued jobs using the same fairness keys as dispatch. */
  queuePosition(id: string): number | null {
    const queued = this.db
      .prepare("SELECT id, priority, user_id, created_at FROM jobs WHERE status = 'queued'")
      .all() as unknown as { id: string; priority: Priority; user_id: string; created_at: number }[]
    const row = queued.find((item) => item.id === id)
    if (!row) return null
    return 1 + queued.filter((item) => this.#ahead(item, row)).length
  }

  #ahead(a: { priority: Priority; user_id: string; created_at: number }, b: { priority: Priority; user_id: string; created_at: number }): boolean {
    const weight = PRIORITY_WEIGHT[a.priority] - PRIORITY_WEIGHT[b.priority]
    if (weight !== 0) return weight > 0
    if (a.created_at !== b.created_at) return a.created_at < b.created_at
    return a.user_id < b.user_id
  }

  estimateWaitSec(job: JobRow): number {
    const depth = (this.db.prepare("SELECT COUNT(*) AS n FROM jobs WHERE status = 'queued' AND created_at < ?").get(job.created_at) as unknown as { n: number }).n
    return Math.round(depth * (job.kind === 'video' ? 90 : 45))
  }

  async create(body: unknown, headerUserId: string | undefined): Promise<CreateJobResult> {
    const input = parse(createSchema, body)
    if (input.webhookUrl) {
      await assertPublicWebhook(input.webhookUrl).catch((error: Error) => {
        throw new HttpError(422, 'invalid_request', `webhookUrl 不可用：${error.message}`)
      })
    }
    const userId = userIdOf(headerUserId, input.userId)
    const now = this.now()
    if (input.idempotencyKey) {
      const existing = this.db
        .prepare('SELECT * FROM jobs WHERE user_id = ? AND idempotency_key = ?')
        .get(userId, input.idempotencyKey) as unknown as JobRow | undefined
      if (existing) return { job: existing, created: false }
    }
    if (this.activeCount(userId) >= this.config.maxQueuedPerUser) {
      throw new HttpError(429, 'quota_exceeded', `每人最多同时排 ${this.config.maxQueuedPerUser} 个任务`, 30)
    }
    const inputJson = JSON.stringify(input.input)
    if (Buffer.byteLength(inputJson) > MAX_INPUT_BYTES) throw new HttpError(422, 'invalid_request', 'input 超过 900 KiB')
    const cost = input.costUnits ?? costFor(input.kind, input.input['duration_sec'] ?? input.input['durationSec'])
    if (this.dailyCost(userId) + cost > this.config.dailyCostUnits) {
      throw new HttpError(429, 'quota_exceeded', `今天的额度不够（已用 ${this.dailyCost(userId)}，本单 ${cost}）`, 3600)
    }
    const id = jobId()
    const timeout = input.timeoutSec ?? this.config.defaultTimeout[input.kind]
    this.db
      .prepare(
        `INSERT INTO jobs (id, user_id, model_key, priority, kind, timeout_sec, cost_units, input, webhook_url,
           idempotency_key, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?)`,
      )
      .run(id, userId, input.modelKey, input.priority, input.kind, timeout, cost, inputJson, input.webhookUrl ?? null, input.idempotencyKey ?? null, now)
    const job = this.#row(id)
    this.hub.publish(id, 'queue', { position: this.queuePosition(id), estimatedWaitSec: this.estimateWaitSec(job) }, now)
    this.hub.wake()
    return { job, created: true }
  }

  row(id: string): JobRow {
    return this.#row(id)
  }

  view(job: JobRow): JobView {
    const artifacts = this.db
      .prepare('SELECT name, mime, bytes, sha256 FROM artifacts WHERE job_id = ? ORDER BY created_at, name')
      .all(job.id) as unknown as ArtifactRow[]
    return {
      id: job.id,
      modelKey: job.model_key,
      userId: job.user_id,
      priority: job.priority,
      kind: job.kind,
      status: job.status,
      queuePosition: job.status === 'queued' ? this.queuePosition(job.id) : null,
      progress: {
        stage: job.progress_stage,
        progress: job.progress,
        step: job.step,
        totalSteps: job.total_steps,
        etaSec: job.eta_sec,
        message: job.message,
      },
      workerId: job.worker_id,
      attempts: job.attempts,
      createdAt: job.created_at,
      assignedAt: job.assigned_at,
      startedAt: job.started_at,
      finishedAt: job.finished_at,
      error: job.error_code
        ? { code: job.error_code, message: job.error_message ?? '', retryable: Boolean(job.error_retryable) }
        : null,
      artifacts: artifacts.map((row) => ({ name: row.name, mime: row.mime, bytes: row.bytes, sha256: row.sha256 })),
    }
  }

  cancel(id: string): JobRow {
    const job = this.#row(id)
    if (job.status === 'cancelling' || job.status === 'cancelled') return job
    if (job.status === 'succeeded' || job.status === 'failed') {
      throw new HttpError(409, 'conflict', job.status === 'succeeded' ? '任务已经成功，不能取消' : '任务已经失败，不能取消')
    }
    const now = this.now()
    if (job.status === 'queued' || job.status === 'assigned') {
      this.db
        .prepare("UPDATE jobs SET status = 'cancelled', finished_at = ?, cancel_requested = 1, cancel_requested_at = ? WHERE id = ?")
        .run(now, now, id)
      const done = this.#row(id)
      this.hub.publish(id, 'done', { status: 'cancelled' }, now)
      this.refreshQueue()
      this.#webhook(done)
      this.hub.wake()
      return done
    }
    this.db
      .prepare(
        "UPDATE jobs SET status = 'cancelling', cancel_requested = 1, cancel_requested_at = COALESCE(cancel_requested_at, ?), progress_stage = 'cancelling' WHERE id = ?",
      )
      .run(now, id)
    this.hub.publish(id, 'stage', { stage: 'cancelling' }, now)
    this.hub.wake()
    return this.#row(id)
  }

  /** Worker reported success; artifacts must match what was uploaded. */
  complete(id: string, body: unknown): JobRow {
    const schema = z.object({
      artifacts: z
        .array(
          z.object({
            name: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/),
            mime: z.string().min(1).max(255),
            bytes: z.number().int().min(0),
            sha256: z.string().regex(/^[0-9a-f]{64}$/),
          }),
        )
        .default([]),
      metrics: z.record(z.unknown()).optional(),
    })
    const input = parse(schema, body)
    const job = this.#row(id)
    if (isTerminal(job.status)) return job
    const stored = this.db.prepare('SELECT name, bytes, sha256 FROM artifacts WHERE job_id = ?').all(id) as unknown as ArtifactRow[]
    const byName = new Map(stored.map((row) => [row.name, row]))
    for (const artifact of input.artifacts) {
      const row = byName.get(artifact.name)
      if (!row || row.bytes !== artifact.bytes || row.sha256 !== artifact.sha256) {
        throw new HttpError(422, 'invalid_request', `产物 ${artifact.name} 与已上传的不一致`)
      }
      this.db.prepare('UPDATE artifacts SET mime = ? WHERE job_id = ? AND name = ?').run(artifact.mime, id, artifact.name)
      byName.delete(artifact.name)
    }
    const now = this.now()
    this.db.prepare("UPDATE jobs SET status = 'succeeded', progress = 1, finished_at = ?, metrics = ? WHERE id = ?").run(now, JSON.stringify(input.metrics ?? {}), id)
    const done = this.#row(id)
    this.hub.publish(id, 'done', { status: 'succeeded' }, now)
    this.#webhook(done)
    this.hub.wake()
    return done
  }

  fail(id: string, body: unknown): JobRow {
    const schema = z.object({
      code: z.string().min(1).max(64),
      retryable: z.boolean().default(false),
      message: z.string().max(2000).default(''),
    })
    const input = parse(schema, body)
    const job = this.#row(id)
    if (isTerminal(job.status)) return job
    return this.#retryOrFail(job, input.code, input.message, input.retryable || RETRYABLE_CODES[input.code] === true)
  }

  #retryOrFail(job: JobRow, code: string, message: string, retryable: boolean): JobRow {
    const now = this.now()
    const canRetry = retryable && job.scheduled_attempts < this.config.maxRetries
    this.db.prepare('INSERT INTO failures (job_id, model_key, code, message, at) VALUES (?, ?, ?, ?, ?)').run(job.id, job.model_key, code, message.slice(0, 1000), now)
    if (!canRetry) {
      this.db
        .prepare(
          "UPDATE jobs SET status = 'failed', error_code = ?, error_message = ?, error_retryable = 0, finished_at = ? WHERE id = ?",
        )
        .run(code, message.slice(0, 1000), now, job.id)
      const failed = this.#row(job.id)
      this.hub.publish(job.id, 'error', { code, message: failed.error_message, retryable: false }, now)
      this.#webhook(failed)
      this.hub.wake()
      return failed
    }
    const delay = this.config.retryBackoffSec[Math.min(job.scheduled_attempts, this.config.retryBackoffSec.length - 1)] ?? 5
    this.db
      .prepare(
        `UPDATE jobs SET status = 'queued', worker_id = NULL, lease_expires_at = NULL, deadline_at = NULL, retry_at = ?,
           scheduled_attempts = scheduled_attempts + 1, cancel_requested = 0, progress = 0, progress_stage = NULL,
           step = NULL, total_steps = NULL, eta_sec = NULL, message = NULL, error_code = ?, error_message = ?, error_retryable = 1,
           assigned_at = NULL, started_at = NULL WHERE id = ?`,
      )
      .run(now + delay, code, message.slice(0, 1000), job.id)
    void this.store.dropJob(this.db, job.id, job.created_at)
    this.hub.publish(job.id, 'error', { code, message, retryable: true, retryInSec: delay }, now)
    this.refreshQueue(job.id)
    this.hub.wake()
    return this.#row(job.id)
  }

  /** Timeout and lease loss: timeout never retries, worker loss does. */
  expire(job: JobRow, code: 'timeout' | 'worker_lost' | 'loading_timeout'): JobRow {
    const message =
      code === 'timeout' ? `超过 ${job.timeout_sec} 秒没跑完` : code === 'loading_timeout' ? '模型加载超时' : 'Worker 失联'
    if (code === 'worker_lost') return this.#retryOrFail(job, code, message, true)
    return this.#retryOrFail(job, code, message, false)
  }

  markCancelled(id: string, reason: string): JobRow {
    const job = this.#row(id)
    if (isTerminal(job.status) && job.status !== 'cancelling') return job
    const now = this.now()
    this.db.prepare("UPDATE jobs SET status = 'cancelled', finished_at = ?, error_code = 'cancelled', error_message = ? WHERE id = ?").run(now, reason.slice(0, 1000), id)
    const done = this.#row(id)
    this.hub.publish(id, 'done', { status: 'cancelled' }, now)
    this.refreshQueue()
    this.#webhook(done)
    this.hub.wake()
    return done
  }

  /** Recomputes queue events after a job appears, moves or finishes. */
  refreshQueue(_changed?: string): void {
    const queued = this.db.prepare("SELECT id FROM jobs WHERE status = 'queued'").all() as unknown as { id: string }[]
    for (const row of queued) {
      const job = this.#row(row.id)
      this.hub.publish(row.id, 'queue', { position: this.queuePosition(row.id), estimatedWaitSec: this.estimateWaitSec(job) }, this.now())
    }
  }

  terminalCountSince(userId: string, since: number): { succeeded: number; failed: number; cancelled: number } {
    const rows = this.db
      .prepare('SELECT status, COUNT(*) AS n FROM jobs WHERE user_id = ? AND finished_at >= ? GROUP BY status')
      .all(userId, since) as unknown as { status: string; n: number }[]
    const out: Record<string, number> = { succeeded: 0, failed: 0, cancelled: 0 }
    for (const row of rows) if (row.status in out) out[row.status] = (out[row.status] ?? 0) + row.n
    return { succeeded: out.succeeded ?? 0, failed: out.failed ?? 0, cancelled: out.cancelled ?? 0 }
  }

  #webhook(job: JobRow): void {
    const artifacts = this.db
      .prepare('SELECT name, mime, bytes, sha256 FROM artifacts WHERE job_id = ? ORDER BY created_at, name')
      .all(job.id) as unknown as ArtifactRow[]
    fireWebhook(
      job,
      {
        jobId: job.id,
        status: job.status,
        modelKey: job.model_key,
        artifacts: artifacts.map((row) => ({ name: row.name, mime: row.mime, bytes: row.bytes, sha256: row.sha256 })),
        error: job.error_code ? { code: job.error_code, message: job.error_message ?? '' } : null,
        finishedAt: job.finished_at ?? this.now(),
      },
      this.config,
      this.log,
    )
  }
}

export function isActiveStatus(status: string): boolean {
  return isActive(status as JobStatus)
}

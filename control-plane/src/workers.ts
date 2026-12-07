import { createHash, randomBytes } from 'node:crypto'
import { z } from 'zod'
import type { Config } from './config.js'
import type { Db } from './db.js'
import type { EventHub } from './events.js'
import { HttpError, parse } from './http.js'
import type { JobService } from './jobs.js'
import type { Scheduler } from './scheduler.js'
import type { JobRow, WorkerRow } from './types.js'

const modelSchema = z.object({
  modelKey: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,127}$/),
  needMib: z.number().int().min(0).max(10_000_000),
  runtimeHeadroomMib: z.number().int().min(0).max(1_000_000).optional(),
  loadSecEst: z.number().int().min(0).max(3600).optional(),
  policy: z.enum(['on_demand', 'resident', 'ephemeral']).default('on_demand'),
})

const registerSchema = z.object({
  workerId: z.string().regex(/^wkr_[a-z0-9]{8,32}$/),
  name: z.string().min(1).max(64),
  gpuName: z.string().min(1).max(128).default('unknown GPU'),
  vramTotalMib: z.number().int().min(0).max(10_000_000),
  version: z.string().max(32).default('unknown'),
  models: z.array(modelSchema).max(64).default([]),
})

const statsSchema = z.object({
  freeMib: z.number().int().min(0),
  usedMib: z.number().int().min(0).default(0),
  externalUsedMib: z.number().int().min(0).default(0),
  managedUsedMib: z.number().int().min(0).default(0),
  loadedModels: z.array(z.string()).max(64).default([]),
  currentModel: z.string().nullable().default(null),
  burstCount: z.number().int().min(0).max(10_000).default(0),
  runningJobs: z.array(z.string()).max(8).default([]),
  state: z.enum(['ready', 'draining', 'unloading', 'error']).default('ready'),
})

export class WorkerService {
  constructor(
    readonly db: Db,
    readonly config: Config,
    readonly hub: EventHub,
    readonly jobs: JobService,
    readonly scheduler: Scheduler,
    readonly now: () => number,
  ) {}

  #row(id: string): WorkerRow {
    const row = this.db.prepare('SELECT * FROM workers WHERE id = ?').get(id) as unknown as WorkerRow | undefined
    if (!row) throw new HttpError(404, 'not_found', '没有这个 worker，先注册')
    return row
  }

  /**
   * Memory numbers come from the worker, but `current_model` and `burst_count`
   * are the scheduler's: a worker's own counters reset to null/0 as soon as it
   * is idle and would erase affinity. Only a model that vanished from the
   * loaded list clears them.
   */
  #writeStats(id: string, input: z.output<typeof statsSchema>): void {
    const row = this.#row(id)
    const active = this.db
      .prepare("SELECT model_key FROM jobs WHERE worker_id = ? AND status IN ('assigned','loading_model','running','uploading') LIMIT 1")
      .get(id) as unknown as { model_key: string } | undefined
    const current =
      row.current_model && (active?.model_key === row.current_model || input.loadedModels.includes(row.current_model))
        ? row.current_model
        : null
    this.db
      .prepare(
        `UPDATE workers SET free_mib = ?, used_mib = ?, external_used_mib = ?, managed_used_mib = ?, loaded_models = ?,
           current_model = ?, burst_count = ?, running_jobs = ?, state = ?, last_seen_at = ? WHERE id = ?`,
      )
      .run(
        input.freeMib,
        input.usedMib,
        input.externalUsedMib,
        input.managedUsedMib,
        JSON.stringify(input.loadedModels),
        current,
        current ? row.burst_count : 0,
        JSON.stringify(input.runningJobs),
        input.state,
        this.now(),
        id,
      )
  }

  register(body: unknown): Record<string, unknown> {
    const input = parse(registerSchema, body)
    const now = this.now()
    const existing = this.db.prepare('SELECT * FROM workers WHERE id = ?').get(input.workerId) as unknown as
      | WorkerRow
      | undefined
    if (existing && existing.last_seen_at > now - this.config.workerStaleSec) {
      throw new HttpError(409, 'worker_online', '同一个 worker id 还在线，先等它退出或换一个 id')
    }
    if (existing) {
      const active = this.db
        .prepare(
          "SELECT * FROM jobs WHERE worker_id = ? AND status IN ('assigned','loading_model','running','uploading','cancelling')",
        )
        .all(input.workerId) as unknown as JobRow[]
      for (const job of active) {
        if (job.status === 'cancelling') this.jobs.markCancelled(job.id, 'worker 重注册')
        else this.jobs.expire(job, 'worker_lost')
      }
    }
    const sessionToken = randomBytes(24).toString('base64url')
    const sessionHash = createHash('sha256').update(sessionToken).digest('hex')
    this.db
      .prepare(
        `INSERT INTO workers (id, name, gpu_name, vram_total_mib, version, session_hash, state, created_at, registered_at, last_seen_at)
         VALUES (?, ?, ?, ?, ?, ?, 'ready', ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET name = excluded.name, gpu_name = excluded.gpu_name, vram_total_mib = excluded.vram_total_mib,
           version = excluded.version, session_hash = excluded.session_hash, state = 'ready', registered_at = excluded.registered_at, last_seen_at = excluded.last_seen_at,
           free_mib = NULL, used_mib = NULL, external_used_mib = NULL, managed_used_mib = NULL,
           loaded_models = '[]', running_jobs = '[]', current_model = NULL, burst_count = 0`,
      )
      .run(input.workerId, input.name, input.gpuName, input.vramTotalMib, input.version, sessionHash, now, now, now)
    this.db.prepare('DELETE FROM worker_models WHERE worker_id = ?').run(input.workerId)
    const insert = this.db.prepare(
      `INSERT INTO worker_models (worker_id, model_key, need_mib, runtime_headroom_mib, load_sec_est, policy)
       VALUES (?, ?, ?, ?, ?, ?)`,
    )
    for (const model of input.models) {
      insert.run(
        input.workerId,
        model.modelKey,
        model.needMib,
        model.runtimeHeadroomMib ?? this.config.defaultRuntimeHeadroomMib,
        model.loadSecEst ?? this.config.defaultLoadSec,
        model.policy,
      )
    }
    console.log(`[worker] ${input.workerId} 注册 ${input.models.length} 个模型，${input.vramTotalMib} MiB`)
    this.hub.wake()
    return {
      protocol: 1,
      reserveMib: this.config.reserveMib,
      heartbeatSec: this.config.heartbeatSec,
      pollHoldSec: this.config.pollHoldSec,
      leaseSec: this.config.leaseSec,
      leaseTtlSec: this.config.leaseTtlSec,
      idleReleaseSec: this.config.idleReleaseSec,
      sessionToken,
    }
  }

  heartbeat(id: string, body: unknown): Record<string, unknown> {
    const input = parse(statsSchema, body)
    this.#writeStats(id, input)
    this.hub.wake()
    return { cancels: this.scheduler.cancelsFor(id), drain: input.state === 'draining' }
  }

  async poll(id: string, body: unknown): Promise<Record<string, unknown> | null> {
    const input = parse(statsSchema, body)
    this.#writeStats(id, input)
    await this.scheduler.waitForPoll(id)
    if (this.db.prepare('SELECT state FROM workers WHERE id = ?').get(id) === undefined) return null
    const assigned = this.db
      .prepare("SELECT * FROM jobs WHERE worker_id = ? AND status = 'assigned' ORDER BY assigned_at LIMIT 1")
      .get(id) as unknown as JobRow | undefined
    // 没单就 204（protocol §4.3）：200 的 body 里一定有 job，worker 才不用猜。
    if (!assigned) return null
    const loading = this.scheduler.accepted(assigned.id, id)
    if (!loading) return null
    const cancels = this.scheduler.cancelsFor(id).filter((jobId) => jobId !== loading.id)
    return { job: this.scheduler.jobPayload(loading), cancels }
  }

  insufficient(id: string, jobId: string, now: number): void {
    const job = this.jobs.row(jobId)
    if (job.worker_id !== id || (job.status !== 'assigned' && job.status !== 'loading_model')) return
    this.db
      .prepare(
        `UPDATE jobs SET status = 'queued', worker_id = NULL, lease_expires_at = NULL, deadline_at = NULL, retry_at = ?,
           progress_stage = NULL WHERE id = ?`,
      )
      .run(now + 2, jobId)
    this.db
      .prepare('INSERT INTO worker_cooldowns (worker_id, model_key, until) VALUES (?, ?, ?) ON CONFLICT (worker_id, model_key) DO UPDATE SET until = excluded.until')
      .run(id, job.model_key, now + 30)
    this.hub.publish(jobId, 'stage', { stage: 'queued', reason: 'insufficient_vram' }, now)
    this.hub.wake()
  }

  /** Marks the worker's memory numbers after an unload or pressure event. */
  refresh(id: string, body: unknown): void {
    const input = parse(statsSchema, body)
    this.#writeStats(id, input)
    this.hub.wake()
  }

  unregister(id: string): void {
    this.#row(id)
    const jobs = this.db
      .prepare("SELECT * FROM jobs WHERE worker_id = ? AND status IN ('assigned','loading_model','running','uploading','cancelling')")
      .all(id) as unknown as JobRow[]
    for (const job of jobs) {
      if (job.status === 'cancelling') this.jobs.markCancelled(job.id, 'worker 退出')
      else this.jobs.expire(job, 'worker_lost')
    }
    this.db.prepare('DELETE FROM workers WHERE id = ?').run(id)
    this.db.prepare('DELETE FROM worker_models WHERE worker_id = ?').run(id)
    this.db.prepare('DELETE FROM worker_cooldowns WHERE worker_id = ?').run(id)
    this.db.prepare('DELETE FROM worker_cancels WHERE worker_id = ?').run(id)
    console.log(`[worker] ${id} 退出`)
    this.hub.wake()
  }
}

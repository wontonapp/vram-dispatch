import type { Config } from './config.js'
import type { Db } from './db.js'
import type { EventHub } from './events.js'
import type { JobService } from './jobs.js'
import { PRIORITY_WEIGHT, type JobRow, type WorkerModelRow, type WorkerRow } from './types.js'

interface Candidate {
  job: JobRow
  userActive: number
  userLastDispatched: number
  affinity: boolean
  starving: boolean
}

interface Admission {
  model: WorkerModelRow
  reclaimed: number
}

const ACTIVE = "'assigned','loading_model','running','uploading'"
const REAP = `${ACTIVE},'cancelling'`

/**
 * One scheduler loop per control plane. Every decision and its inputs are in
 * SQLite, so a restart only loses the current tick. Dispatch is serialized by
 * `#busy`; capacity is one job per worker.
 */
export class Scheduler {
  #timer: NodeJS.Timeout | null = null
  #busy = false
  #stopped = false

  constructor(
    readonly db: Db,
    readonly config: Config,
    readonly jobs: JobService,
    readonly hub: EventHub,
    readonly now: () => number,
  ) {}

  start(): void {
    if (this.#timer) return
    const loop = async () => {
      if (this.#stopped) return
      await this.tick().catch((error: unknown) => console.error('[scheduler] tick failed', error))
      if (!this.#stopped) this.#timer = setTimeout(() => void loop(), this.config.schedulerTickMs).unref()
    }
    this.hub.onCluster(() => void this.tick().catch(() => undefined))
    void loop()
  }

  stop(): void {
    this.#stopped = true
    clearTimeout(this.#timer ?? undefined)
  }

  async tick(): Promise<void> {
    if (this.#busy) return
    this.#busy = true
    try {
      const now = this.now()
      this.#reapLost(now)
      this.#enforceTimeouts(now)
      this.#prune(now)
      await this.dispatch()
    } finally {
      this.#busy = false
    }
  }

  /** A lease older than the TTL means the worker vanished mid-job. */
  #reapLost(now: number): void {
    const rows = this.db
      .prepare(`SELECT * FROM jobs WHERE status IN (${REAP}) AND lease_expires_at IS NOT NULL AND lease_expires_at < ?`)
      .all(now) as unknown as JobRow[]
    for (const job of rows) {
      if (job.status === 'cancelling') {
        this.jobs.markCancelled(job.id, 'worker 失联前已取消')
        continue
      }
      if (job.worker_id) this.#rememberCancel(job.worker_id, job.id, now)
      this.jobs.expire(job, 'worker_lost')
    }
  }

  #enforceTimeouts(now: number): void {
    const stuck = this.db
      .prepare('SELECT * FROM jobs WHERE status = \'cancelling\' AND cancel_requested_at IS NOT NULL AND cancel_requested_at + 60 < ?')
      .all(now) as unknown as JobRow[]
    for (const job of stuck) this.jobs.markCancelled(job.id, '取消后 60 秒没收尾')
    const rows = this.db
      .prepare(
        `SELECT * FROM jobs WHERE status IN (${ACTIVE}) AND (deadline_at <= ? OR
          (status = 'loading_model' AND assigned_at + ? <= ?))`,
      )
      .all(now, this.config.loadingTimeoutSec, now) as unknown as JobRow[]
    for (const job of rows) {
      if (job.status === 'cancelling') continue
      const loadingTimeout = job.status === 'loading_model' && job.assigned_at !== null && job.assigned_at + this.config.loadingTimeoutSec <= now
      if (job.status !== 'assigned' && job.status !== 'loading_model') {
        this.db
        .prepare("UPDATE jobs SET status = 'cancelling', cancel_requested = 1, cancel_requested_at = ?, progress_stage = 'cancelling' WHERE id = ?")
        .run(now, job.id)
        this.hub.publish(job.id, 'stage', { stage: 'cancelling' }, now)
      } else if (job.worker_id) {
        this.#rememberCancel(job.worker_id, job.id, now)
      }
      if (job.worker_id) this.#rememberCancel(job.worker_id, job.id, now)
      this.jobs.expire(this.jobs.row(job.id), loadingTimeout ? 'loading_timeout' : 'timeout')
    }
  }

  #rememberCancel(workerId: string, jobId: string, now: number): void {
    this.db
      .prepare('INSERT INTO worker_cancels (worker_id, job_id, until) VALUES (?, ?, ?) ON CONFLICT (worker_id, job_id) DO UPDATE SET until = excluded.until')
      .run(workerId, jobId, now + 300)
  }

  #prune(now: number): void {
    this.db.prepare('DELETE FROM worker_cooldowns WHERE until < ?').run(now)
    this.db.prepare('DELETE FROM worker_cancels WHERE until < ?').run(now)
  }

  /** Pending cancels for a worker: explicit requests plus stale assignments. */
  cancelsFor(workerId: string): string[] {
    const rows = this.db
      .prepare(
        `SELECT job_id FROM (
           SELECT job_id FROM worker_cancels WHERE worker_id = ? AND until > ?
           UNION
           SELECT id AS job_id FROM jobs WHERE worker_id = ? AND status = 'cancelling'
         ) ORDER BY job_id`,
      )
      .all(workerId, this.now(), workerId) as unknown as { job_id: string }[]
    return rows.map((row) => row.job_id)
  }

  #hasActive(workerId: string): boolean {
    return (
      this.db
        .prepare(`SELECT 1 FROM jobs WHERE worker_id = ? AND status IN (${ACTIVE},'cancelling') LIMIT 1`)
        .get(workerId) !== undefined
    )
  }

  #queued(now: number): JobRow[] {
    return this.db
      .prepare("SELECT * FROM jobs WHERE status = 'queued' AND (retry_at IS NULL OR retry_at <= ?) ORDER BY created_at")
      .all(now) as unknown as JobRow[]
  }

  /**
   * Given free memory and the models the worker has loaded while idle, checks
   * whether the model can be admitted. Resident idle models are not evicted.
   */
  #admit(worker: WorkerRow, model: WorkerModelRow): Admission | null {
    if (worker.vram_total_mib <= 0) return null
    const loaded = JSON.parse(worker.loaded_models) as string[]
    const free = worker.free_mib ?? 0
    const reserve = this.config.reserveMib
    if (loaded.includes(model.model_key)) {
      return free >= model.runtime_headroom_mib + reserve ? { model, reclaimed: 0 } : null
    }
    const idle = this.db
      .prepare('SELECT model_key, need_mib, policy FROM worker_models WHERE worker_id = ?')
      .all(worker.id) as unknown as WorkerModelRow[]
    const idleKeys = new Set(loaded)
    let reclaimed = 0
    // The worker evicts idle models including resident ones (resident last), so
    // the same memory counts here; otherwise large residents block every switch.
    for (const row of idle) if (idleKeys.has(row.model_key)) reclaimed += row.need_mib
    return free + reclaimed >= model.need_mib + reserve ? { model, reclaimed } : null
  }

  /** Pure ranking; exported for tests. */
  rank(worker: WorkerRow, queued: JobRow[], activeByUser: Map<string, number>, lastByUser: Map<string, number>, now: number): Candidate[] {
    const models = new Set(
      (this.db.prepare('SELECT model_key FROM worker_models WHERE worker_id = ?').all(worker.id) as unknown as { model_key: string }[]).map(
        (row) => row.model_key,
      ),
    )
    const cooled = new Set(
      (
        this.db.prepare('SELECT model_key FROM worker_cooldowns WHERE worker_id = ? AND until > ?').all(worker.id, now) as unknown as {
          model_key: string
        }[]
      ).map((row) => row.model_key),
    )
    const current = worker.current_model
    const eligible = queued.filter((job) => models.has(job.model_key) && !cooled.has(job.model_key))
    const starving = eligible.find((job) => job.created_at + this.config.maxStarveSec <= now && job.model_key !== current)
    const candidates: Candidate[] = []
    for (const job of eligible) {
      candidates.push({
        job,
        userActive: activeByUser.get(job.user_id) ?? 0,
        userLastDispatched: lastByUser.get(job.user_id) ?? 0,
        affinity: current === job.model_key && worker.burst_count < this.config.maxAffinityBurst,
        starving: starving?.model_key === job.model_key,
      })
    }
    return candidates.sort((a, b) => {
      if (a.starving !== b.starving) return a.starving ? -1 : 1
      const priority = PRIORITY_WEIGHT[b.job.priority] - PRIORITY_WEIGHT[a.job.priority]
      if (priority !== 0) return priority
      if (a.userActive !== b.userActive) return a.userActive - b.userActive
      if (a.affinity !== b.affinity) return a.affinity ? -1 : 1
      if (a.userLastDispatched !== b.userLastDispatched) return a.userLastDispatched - b.userLastDispatched
      return a.job.created_at - b.job.created_at
    })
  }

  async dispatch(): Promise<void> {
    const now = this.now()
    const workers = this.db
      .prepare("SELECT * FROM workers WHERE state != 'draining' AND last_seen_at > ? ORDER BY created_at")
      .all(now - this.config.workerStaleSec) as unknown as WorkerRow[]
    if (workers.length === 0) return
    for (const worker of workers) {
      if (this.#hasActive(worker.id)) continue
      const queued = this.#queued(now)
      if (queued.length === 0) return
      const activeByUser = new Map(
        (
          this.db
            .prepare(
              `SELECT user_id, COUNT(*) AS n FROM jobs WHERE status IN (${ACTIVE},'cancelling') GROUP BY user_id`,
            )
            .all() as unknown as { user_id: string; n: number }[]
        ).map((row) => [row.user_id, row.n]),
      )
      const lastByUser = new Map(
        (this.db.prepare('SELECT user_id, last_dispatched_at FROM user_stats').all() as unknown as {
          user_id: string
          last_dispatched_at: number
        }[]).map((row) => [row.user_id, row.last_dispatched_at]),
      )
      const ranked = this.rank(worker, queued, activeByUser, lastByUser, now)
      for (const candidate of ranked) {
        const model = this.db
          .prepare('SELECT * FROM worker_models WHERE worker_id = ? AND model_key = ?')
          .get(worker.id, candidate.job.model_key) as unknown as WorkerModelRow | undefined
        if (!model) continue
        const admission = this.#admit(worker, model)
        if (!admission) continue
        if (await this.#assign(candidate.job, worker, model, admission, now)) break
      }
    }
  }

  #assign(job: JobRow, worker: WorkerRow, model: WorkerModelRow, admission: Admission, now: number): boolean {
    const changed = this.db
      .prepare(
        `UPDATE jobs SET status = 'assigned', worker_id = ?, attempts = attempts + 1, assigned_at = ?, deadline_at = ?,
           lease_expires_at = ?, retry_at = NULL, progress = 0, progress_stage = 'assigned', step = NULL, total_steps = NULL,
           eta_sec = NULL, message = NULL
         WHERE id = ? AND status = 'queued'`,
      )
      .run(worker.id, now, now + job.timeout_sec, now + this.config.leaseTtlSec, job.id).changes
    if (changed === 0) return false
    const same = worker.current_model === job.model_key
    this.db
      .prepare('UPDATE workers SET current_model = ?, burst_count = ? WHERE id = ?')
      .run(job.model_key, same ? worker.burst_count + 1 : 1, worker.id)
    this.db
      .prepare('INSERT INTO user_stats (user_id, last_dispatched_at) VALUES (?, ?) ON CONFLICT (user_id) DO UPDATE SET last_dispatched_at = excluded.last_dispatched_at')
      .run(job.user_id, now)
    this.hub.publish(job.id, 'stage', { stage: 'assigned', workerId: worker.id, reclaimedMib: admission.reclaimed }, now)
    this.jobs.refreshQueue()
    this.hub.wake()
    this.log.info(`job ${job.id} -> ${worker.id} (${job.model_key}, 卸 ${admission.reclaimed} MiB)`)
    return true
  }

  get log(): { info: (message: string) => void } {
    return { info: (message) => console.log(message) }
  }

  /**
   * Wakes a waiting poll exactly once the worker can accept a job. Even an
   * idle control plane holds briefly, otherwise a worker whose view and the DB
   * disagree can spin on 204 without ever yielding.
   */
  async waitForPoll(workerId: string): Promise<void> {
    const deadline = Date.now() + Math.max(1, this.config.pollHoldSec) * 1000
    while (Date.now() < deadline && !this.#hasActive(workerId)) {
      await this.hub.wait(Math.max(0, Math.min(1000, deadline - Date.now())))
      if (this.db.prepare("SELECT state FROM workers WHERE id = ?").get(workerId) === undefined) return
    }
  }

  /** A worker took an assignment: moves it to loading and sets a fresh lease. */
  accepted(jobId: string, workerId: string): JobRow | null {
    const now = this.now()
    const job = this.jobs.row(jobId)
    if (job.worker_id !== workerId || job.status !== 'assigned') return null
    this.db.prepare("UPDATE jobs SET status = 'loading_model', progress_stage = 'loading_model', lease_expires_at = ? WHERE id = ?").run(now + this.config.leaseTtlSec, jobId)
    // The worker just took this attempt; a cancel sent for the previous attempt
    // is stale and must not kill the new one.
    this.db.prepare('DELETE FROM worker_cancels WHERE worker_id = ? AND job_id = ?').run(workerId, jobId)
    this.hub.publish(jobId, 'stage', { stage: 'loading_model' }, now)
    return this.jobs.row(jobId)
  }

  jobPayload(job: JobRow): Record<string, unknown> {
    return {
      jobId: job.id,
      modelKey: job.model_key,
      input: JSON.parse(job.input) as unknown,
      timeoutSec: job.timeout_sec,
      costUnits: job.cost_units,
    }
  }
}

import type { Db } from './db.js'
import type { JobRow } from './types.js'

export interface Sink {
  write(chunk: string): boolean | void
  close(): void
}

function frame(id: number, event: string, data: unknown): string {
  return `id: ${id}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`
}

/**
 * In-process fan-out for job and cluster SSE. Job events are persisted so a
 * reconnect can replay them; cluster updates are coalesced because they are
 * snapshots of live state, not history.
 */
export class EventHub {
  readonly #db: Db
  readonly #jobSinks = new Map<string, Set<Sink>>()
  readonly #clusterSinks = new Set<Sink>()
  readonly #waiters = new Set<() => void>()
  #clusterTimer: NodeJS.Timeout | null = null
  readonly #clusterListeners = new Set<() => void>()

  constructor(db: Db) {
    this.#db = db
  }

  publish(jobId: string, type: string, data: unknown, now: number): void {
    const info = this.#db
      .prepare('INSERT INTO job_events (job_id, type, data, created_at) VALUES (?, ?, ?, ?)')
      .run(jobId, type, JSON.stringify(data), now)
    const chunk = frame(Number(info.lastInsertRowid), type, data)
    const terminal = type === 'done' || (type === 'error' && (data as { retryable?: boolean }).retryable === false)
    for (const sink of [...(this.#jobSinks.get(jobId) ?? [])]) {
      sink.write(chunk)
      if (terminal) sink.close()
    }
    this.markCluster()
  }

  /** Sends stored events after `lastId`; returns the last stored id. */
  replay(jobId: string, lastId: number, sink: Sink): number {
    const rows = this.#db
      .prepare('SELECT id, type, data FROM job_events WHERE job_id = ? AND id > ? ORDER BY id')
      .all(jobId, lastId) as unknown as { id: number; type: string; data: string }[]
    for (const row of rows) sink.write(frame(row.id, row.type, JSON.parse(row.data) as unknown))
    return rows.at(-1)?.id ?? lastId
  }

  subscribeJob(jobId: string, sink: Sink): () => void {
    let set = this.#jobSinks.get(jobId)
    if (!set) {
      set = new Set()
      this.#jobSinks.set(jobId, set)
    }
    set.add(sink)
    return () => {
      set.delete(sink)
      if (set.size === 0) this.#jobSinks.delete(jobId)
    }
  }

  subscribeCluster(sink: Sink): () => void {
    this.#clusterSinks.add(sink)
    return () => this.#clusterSinks.delete(sink)
  }

  onCluster(listener: () => void): () => void {
    this.#clusterListeners.add(listener)
    return () => this.#clusterListeners.delete(listener)
  }

  /** Debounced so a burst of job updates becomes one status render. */
  markCluster(): void {
    if (this.#clusterTimer) return
    this.#clusterTimer = setTimeout(() => {
      this.#clusterTimer = null
      for (const listener of this.#clusterListeners) listener()
    }, 500)
    this.#clusterTimer.unref()
  }

  publishCluster(data: unknown): void {
    if (this.#clusterSinks.size === 0) return
    const chunk = `event: cluster\ndata: ${JSON.stringify(data)}\n\n`
    for (const sink of this.#clusterSinks) sink.write(chunk)
  }

  /** Wakes scheduler loops waiting on new work or free capacity. */
  wake(): void {
    for (const waiter of this.#waiters) waiter()
    this.#waiters.clear()
    this.markCluster()
  }

  wait(ms: number): Promise<void> {
    if (ms <= 0) return Promise.resolve()
    const { promise, resolve } = Promise.withResolvers<void>()
    const done = () => {
      clearTimeout(timer)
      this.#waiters.delete(done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    timer.unref()
    this.#waiters.add(done)
    return promise
  }
}

export function jobSnapshot(job: JobRow): Record<string, unknown> {
  return {
    id: job.id,
    modelKey: job.model_key,
    userId: job.user_id,
    priority: job.priority,
    kind: job.kind,
    status: job.status,
    workerId: job.worker_id,
    attempts: job.attempts,
    progress: {
      stage: job.progress_stage,
      progress: job.progress,
      step: job.step,
      totalSteps: job.total_steps,
      etaSec: job.eta_sec,
      message: job.message,
    },
    createdAt: job.created_at,
    assignedAt: job.assigned_at,
    startedAt: job.started_at,
    finishedAt: job.finished_at,
    error: job.error_code ? { code: job.error_code, message: job.error_message, retryable: Boolean(job.error_retryable) } : null,
  }
}

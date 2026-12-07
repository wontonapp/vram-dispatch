import type { Db } from './db.js'
import type { JobRow, WorkerRow } from './types.js'

const RUNNING = "'assigned','loading_model','running','uploading','cancelling'"

interface FailureRow {
  job_id: string
  model_key: string
  code: string
  message: string
  at: number
}

/**
 * Public status payload. Prompts, user ids, job ids, worker ids/names and raw
 * error text stay out; only aggregate-safe fields are exposed.
 */
export function clusterStatus(db: Db, now: number, lostSec: number): Record<string, unknown> {
  const workers = db.prepare('SELECT * FROM workers ORDER BY created_at').all() as unknown as WorkerRow[]
  const running = db
    .prepare(`SELECT * FROM jobs WHERE status IN (${RUNNING}) ORDER BY assigned_at`)
    .all() as unknown as JobRow[]
  const failures = db
    .prepare('SELECT job_id, model_key, code, message, at FROM failures WHERE at > ? ORDER BY at DESC LIMIT 20')
    .all(now - 86_400) as unknown as FailureRow[]
  const perModel = db
    .prepare("SELECT model_key, COUNT(*) AS n FROM jobs WHERE status = 'queued' GROUP BY model_key ORDER BY n DESC")
    .all() as unknown as { model_key: string; n: number }[]
  const queued = db
    .prepare("SELECT id, model_key, kind, priority, created_at FROM jobs WHERE status = 'queued' ORDER BY created_at LIMIT 50")
    .all() as unknown as { id: string; model_key: string; kind: string; priority: string; created_at: number }[]
  return {
    generatedAt: now,
    queue: {
      total: perModel.reduce((sum, row) => sum + row.n, 0),
      byModel: perModel.map((row) => ({ modelKey: row.model_key, queued: row.n })),
      jobs: queued.map((row) => ({
        modelKey: row.model_key,
        kind: row.kind,
        priority: row.priority,
        waitingSec: Math.max(0, now - row.created_at),
      })),
    },
    workers: workers.map((worker, index) => ({
      index,
      gpuName: worker.gpu_name,
      vramTotalMib: worker.vram_total_mib,
      freeMib: worker.free_mib,
      externalUsedMib: worker.external_used_mib,
      managedUsedMib: worker.managed_used_mib,
      state: worker.last_seen_at < now - lostSec ? 'offline' : worker.state,
      loadedModels: JSON.parse(worker.loaded_models) as string[],
      running: running
        .filter((job) => job.worker_id === worker.id)
        .map((job) => ({
          modelKey: job.model_key,
          progress: job.progress,
          startedAt: job.started_at,
        })),
      lastSeenAt: worker.last_seen_at,
    })),
    recentFailures: failures.map((row) => ({
      modelKey: row.model_key,
      code: row.code,
      at: row.at,
    })),
  }
}

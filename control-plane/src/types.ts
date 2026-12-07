export type Priority = 'high' | 'normal' | 'low'
export type JobKind = 'image' | 'video' | 'music' | 'upscale'
export type Policy = 'on_demand' | 'resident' | 'ephemeral'
export type JobStatus =
  | 'queued'
  | 'assigned'
  | 'loading_model'
  | 'running'
  | 'uploading'
  | 'cancelling'
  | 'succeeded'
  | 'failed'
  | 'cancelled'

export const ACTIVE_STATUSES = [
  'queued',
  'assigned',
  'loading_model',
  'running',
  'uploading',
  'cancelling',
] as const

export const TERMINAL_STATUSES = ['succeeded', 'failed', 'cancelled'] as const

export const PRIORITY_WEIGHT: Record<Priority, number> = { high: 30, normal: 20, low: 10 }

export const RETRYABLE_CODES: Record<string, true> = {
  worker_lost: true,
  vram_preempted: true,
  runner_crashed: true,
  transient_network: true,
}

export interface JobRow {
  id: string
  user_id: string
  model_key: string
  priority: Priority
  kind: JobKind
  timeout_sec: number
  cost_units: number
  input: string
  webhook_url: string | null
  idempotency_key: string | null
  status: JobStatus
  worker_id: string | null
  attempts: number
  retry_at: number | null
  lease_expires_at: number | null
  deadline_at: number | null
  cancel_requested: number
  progress_stage: string | null
  progress: number
  step: number | null
  total_steps: number | null
  eta_sec: number | null
  message: string | null
  error_code: string | null
  error_message: string | null
  error_retryable: number | null
  scheduled_attempts: number
  created_at: number
  assigned_at: number | null
  started_at: number | null
  finished_at: number | null
  metrics: string | null
}

export interface WorkerRow {
  id: string
  name: string
  gpu_name: string
  vram_total_mib: number
  version: string
  state: string
  free_mib: number | null
  used_mib: number | null
  external_used_mib: number | null
  managed_used_mib: number | null
  loaded_models: string
  running_jobs: string
  current_model: string | null
  burst_count: number
  created_at: number
  registered_at: number
  last_seen_at: number
}

export interface WorkerModelRow {
  worker_id: string
  model_key: string
  need_mib: number
  runtime_headroom_mib: number
  load_sec_est: number
  policy: Policy
}

export interface ArtifactRow {
  job_id: string
  name: string
  mime: string
  bytes: number
  sha256: string
  created_at: number
}

export interface JobView {
  id: string
  modelKey: string
  userId: string
  priority: Priority
  kind: JobKind
  status: JobStatus
  queuePosition: number | null
  progress: {
    stage: string | null
    progress: number
    step: number | null
    totalSteps: number | null
    etaSec: number | null
    message: string | null
  }
  workerId: string | null
  attempts: number
  createdAt: number
  assignedAt: number | null
  startedAt: number | null
  finishedAt: number | null
  error: { code: string; message: string; retryable: boolean } | null
  artifacts: { name: string; mime: string; bytes: number; sha256: string }[]
}

export function isActive(status: JobStatus): boolean {
  return (ACTIVE_STATUSES as readonly string[]).includes(status)
}

export function isTerminal(status: JobStatus): boolean {
  return (TERMINAL_STATUSES as readonly string[]).includes(status)
}

export function costFor(kind: JobKind, durationSec: unknown): number {
  if (kind === 'image') return 1
  if (kind === 'music' || kind === 'upscale') return 3
  return typeof durationSec === 'number' && durationSec > 5 ? 8 : 4
}

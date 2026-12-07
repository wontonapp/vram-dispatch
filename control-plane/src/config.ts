import path from 'node:path'
import { z } from 'zod'

const PLACEHOLDER = /change[-_]?me|replace[-_]?me|example|dev[-_]/i
const token = z
  .string()
  .trim()
  .min(16, '至少 16 字符')
  .refine((value) => !PLACEHOLDER.test(value), '看起来还是占位令牌')
  .refine((value) => new Set(value).size >= 6, '令牌熵太低，重复字符太多')

const bool = z.enum(['true', 'false']).transform((value) => value === 'true')
const int = (fallback: number, min = 0, max = Number.MAX_SAFE_INTEGER) =>
  z.coerce.number().int().min(min).max(max).default(fallback)

const envSchema = z.object({
  HOST: z.string().default('0.0.0.0'),
  PORT: int(3700, 1, 65535),
  API_TOKEN: token,
  WORKER_TOKEN: token,
  WEBHOOK_SECRET: z.string().optional().transform((value) => value || undefined),
  DB_PATH: z.string().default('./data/dispatch.db'),
  ARTIFACTS_DIR: z.string().default('./data/artifacts'),
  PUBLIC_DIR: z.string().optional().transform((value) => value || undefined),
  MAX_QUEUED_PER_USER: int(5, 1, 100),
  DAILY_COST_UNITS: int(100, 1, 1_000_000),
  MAX_RETRIES: int(2, 0, 10),
  RETRY_BACKOFF_SEC: z.string().default('5,15'),
  DEFAULT_TIMEOUT_IMAGE: int(180, 10, 3600),
  DEFAULT_TIMEOUT_VIDEO: int(600, 10, 3600),
  DEFAULT_TIMEOUT_MUSIC: int(300, 10, 3600),
  DEFAULT_TIMEOUT_UPSCALE: int(300, 10, 3600),
  LOADING_TIMEOUT_SEC: int(300, 10, 3600),
  LEASE_TTL_SEC: int(30, 5, 300),
  LEASE_SEC: int(10, 1, 60),
  HEARTBEAT_SEC: int(5, 1, 60),
  POLL_HOLD_SEC: int(20, 0, 60),
  WORKER_LOST_SEC: int(30, 5, 600),
  RESERVE_MIB: int(2048, 0, 1_000_000),
  MAX_AFFINITY_BURST: int(3, 0, 100),
  MAX_STARVE_SEC: int(180, 0, 86_400),
  IDLE_RELEASE_SEC: int(600, 0, 86_400),
  DEFAULT_RUNTIME_HEADROOM_MIB: int(1500, 0, 100_000),
  DEFAULT_LOAD_SEC: int(45, 0, 3600),
  ARTIFACT_RETENTION_DAYS: int(14, 1, 3650),
  ARTIFACT_MAX_FILE_BYTES: int(10 * 1024 ** 3, 1024, 1024 ** 4),
  ARTIFACT_TOTAL_BYTES: int(200 * 1024 ** 3, 1024, 100 * 1024 ** 4),
  WEBHOOK_TIMEOUT_SEC: int(10, 1, 120),
  SCHEDULER_TICK_MS: int(1000, 50, 60_000),
  WORKER_STALE_SEC: int(15, 5, 600),
  TRUST_PROXY: bool.default('false'),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
}).superRefine((value, ctx) => {
  if (value.API_TOKEN === value.WORKER_TOKEN) {
    ctx.addIssue({ code: z.ZodIssueCode.custom, path: ['WORKER_TOKEN'], message: '不能和 API_TOKEN 相同' })
  }
})

export interface Config {
  host: string
  port: number
  apiToken: string
  workerToken: string
  webhookSecret?: string
  dbPath: string
  artifactsDir: string
  publicDir: string
  maxQueuedPerUser: number
  dailyCostUnits: number
  maxRetries: number
  retryBackoffSec: number[]
  defaultTimeout: Record<'image' | 'video' | 'music' | 'upscale', number>
  loadingTimeoutSec: number
  leaseTtlSec: number
  leaseSec: number
  heartbeatSec: number
  pollHoldSec: number
  workerLostSec: number
  reserveMib: number
  maxAffinityBurst: number
  maxStarveSec: number
  idleReleaseSec: number
  defaultRuntimeHeadroomMib: number
  defaultLoadSec: number
  artifactRetentionDays: number
  artifactMaxFileBytes: number
  artifactTotalBytes: number
  webhookTimeoutSec: number
  schedulerTickMs: number
  workerStaleSec: number
  trustProxy: boolean
  logLevel: string
}

function parseBackoff(value: string): number[] {
  const parts = value.split(',').map((part) => Number(part.trim()))
  if (parts.length === 0 || parts.some((part) => !Number.isFinite(part) || part < 0)) {
    throw new Error('RETRY_BACKOFF_SEC 要逗号分隔的秒数，如 5,15')
  }
  return parts
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const parsed = envSchema.parse(env)
  return {
    host: parsed.HOST,
    port: parsed.PORT,
    apiToken: parsed.API_TOKEN,
    workerToken: parsed.WORKER_TOKEN,
    webhookSecret: parsed.WEBHOOK_SECRET,
    dbPath: path.resolve(parsed.DB_PATH),
    artifactsDir: path.resolve(parsed.ARTIFACTS_DIR),
    publicDir: path.resolve(parsed.PUBLIC_DIR ?? new URL('../public', import.meta.url).pathname),
    maxQueuedPerUser: parsed.MAX_QUEUED_PER_USER,
    dailyCostUnits: parsed.DAILY_COST_UNITS,
    maxRetries: parsed.MAX_RETRIES,
    retryBackoffSec: parseBackoff(parsed.RETRY_BACKOFF_SEC),
    defaultTimeout: {
      image: parsed.DEFAULT_TIMEOUT_IMAGE,
      video: parsed.DEFAULT_TIMEOUT_VIDEO,
      music: parsed.DEFAULT_TIMEOUT_MUSIC,
      upscale: parsed.DEFAULT_TIMEOUT_UPSCALE,
    },
    loadingTimeoutSec: parsed.LOADING_TIMEOUT_SEC,
    leaseTtlSec: parsed.LEASE_TTL_SEC,
    leaseSec: parsed.LEASE_SEC,
    heartbeatSec: parsed.HEARTBEAT_SEC,
    pollHoldSec: parsed.POLL_HOLD_SEC,
    workerLostSec: parsed.WORKER_LOST_SEC,
    reserveMib: parsed.RESERVE_MIB,
    maxAffinityBurst: parsed.MAX_AFFINITY_BURST,
    maxStarveSec: parsed.MAX_STARVE_SEC,
    idleReleaseSec: parsed.IDLE_RELEASE_SEC,
    defaultRuntimeHeadroomMib: parsed.DEFAULT_RUNTIME_HEADROOM_MIB,
    defaultLoadSec: parsed.DEFAULT_LOAD_SEC,
    artifactRetentionDays: parsed.ARTIFACT_RETENTION_DAYS,
    artifactMaxFileBytes: parsed.ARTIFACT_MAX_FILE_BYTES,
    artifactTotalBytes: parsed.ARTIFACT_TOTAL_BYTES,
    webhookTimeoutSec: parsed.WEBHOOK_TIMEOUT_SEC,
    schedulerTickMs: parsed.SCHEDULER_TICK_MS,
    workerStaleSec: parsed.WORKER_STALE_SEC,
    trustProxy: parsed.TRUST_PROXY,
    logLevel: parsed.LOG_LEVEL,
  }
}

import { createHash } from 'node:crypto'
import { mkdtemp, mkdir } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import type { Built } from '../src/server.js'
import { buildServer } from '../src/server.js'
import type { Config } from '../src/config.js'

export const API = 'Bearer test-api-token-000000'
export const WORKER = 'test-worker-token-0000'
export const WORKER_ID = 'wkr_testworker0001'

export interface Harness {
  built: Built
  config: Config
  clock: { now: () => number; advance: (seconds: number) => void }
  dir: string
  workerToken: string
  close: () => Promise<void>
}

export async function harness(overrides: Partial<Config> = {}): Promise<Harness> {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'vram-test-'))
  const publicDir = path.join(dir, 'public')
  await mkdir(publicDir, { recursive: true })
  let seconds = 1_760_000_000
  const clock = {
    now: () => seconds,
    advance: (amount: number) => {
      seconds += amount
    },
  }
  const config: Config = {
    host: '127.0.0.1',
    port: 0,
    apiToken: 'test-api-token-000000',
    workerToken: 'test-worker-token-0000',
    dbPath: path.join(dir, 'dispatch.db'),
    artifactsDir: path.join(dir, 'artifacts'),
    publicDir,
    maxQueuedPerUser: 5,
    dailyCostUnits: 100,
    maxRetries: 2,
    retryBackoffSec: [5, 15],
    defaultTimeout: { image: 180, video: 600, music: 300, upscale: 300 },
    loadingTimeoutSec: 300,
    leaseTtlSec: 30,
    leaseSec: 10,
    heartbeatSec: 5,
    pollHoldSec: 0,
    workerLostSec: 30,
    reserveMib: 2048,
    maxAffinityBurst: 3,
    maxStarveSec: 180,
    idleReleaseSec: 600,
    defaultRuntimeHeadroomMib: 1500,
    defaultLoadSec: 45,
    artifactRetentionDays: 14,
    artifactMaxFileBytes: 10 * 1024 * 1024,
    artifactTotalBytes: 100 * 1024 * 1024,
    webhookTimeoutSec: 2,
    schedulerTickMs: 1000,
    workerStaleSec: 15,
    trustProxy: false,
    logLevel: 'silent',
    ...overrides,
  }
  const built = await buildServer(config, clock.now)
  return {
    built,
    config,
    clock,
    dir,
    workerToken: '',
    close: async () => {
      await built.close()
    },
  }
}

export async function registerWorker(
  h: Harness,
  models: { modelKey: string; needMib: number; policy?: string }[] = [{ modelKey: 'fake-image', needMib: 23500 }],
  free = 30_000,
): Promise<void> {
  const response = await h.built.app.inject({
    method: 'POST',
    url: '/internal/workers/register',
    headers: { 'x-worker-token': WORKER },
    payload: {
      workerId: WORKER_ID,
      name: 'gpu-test',
      gpuName: 'Fake GPU',
      vramTotalMib: 32_768,
      version: 'test',
      models,
    },
  })
  if (response.statusCode !== 200) throw new Error(`register failed: ${response.body}`)
  h.workerToken = (response.json() as { sessionToken: string }).sessionToken
  await heartbeat(h, free)
}

export async function heartbeat(
  h: Harness,
  free = 30_000,
  extra: Record<string, unknown> = {},
): Promise<{ cancels: string[] }> {
  const response = await h.built.app.inject({
    method: 'POST',
    url: `/internal/workers/${WORKER_ID}/heartbeat`,
    headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
    payload: {
      freeMib: free,
      usedMib: 32_768 - free,
      externalUsedMib: 0,
      managedUsedMib: 0,
      loadedModels: [],
      currentModel: null,
      burstCount: 0,
      runningJobs: [],
      state: 'ready',
      ...extra,
    },
  })
  return response.json() as { cancels: string[] }
}

export async function submit(h: Harness, userId: string, modelKey = 'fake-image', extra: Record<string, unknown> = {}): Promise<string> {
  const response = await h.built.app.inject({
    method: 'POST',
    url: '/v1/jobs',
    headers: { authorization: API, 'x-on-behalf-of': userId },
    payload: { modelKey, input: { prompt: 'x' }, ...extra },
  })
  if (response.statusCode !== 202) throw new Error(`submit failed: ${response.statusCode} ${response.body}`)
  return (response.json() as { jobId: string }).jobId
}

export async function poll(h: Harness, free = 30_000): Promise<Record<string, unknown> | null> {
  const response = await h.built.app.inject({
    method: 'POST',
    url: `/internal/workers/${WORKER_ID}/poll`,
    headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
    payload: {
      freeMib: free,
      usedMib: 32_768 - free,
      externalUsedMib: 0,
      managedUsedMib: 0,
      loadedModels: [],
      currentModel: null,
      burstCount: 0,
      runningJobs: [],
      state: 'ready',
    },
  })
  return response.statusCode === 204 ? null : (response.json() as Record<string, unknown>)
}

export async function job(h: Harness, id: string): Promise<Record<string, unknown>> {
  const response = await h.built.app.inject({ method: 'GET', url: `/v1/jobs/${id}`, headers: { authorization: API, 'x-on-behalf-of': 'u_a' } })
  return response.json() as Record<string, unknown>
}

/** Submits, ticks, polls and returns the job id the worker was handed. */
export async function takeJob(h: Harness, userId = 'u_a', modelKey = 'fake-image'): Promise<string> {
  await submit(h, userId, modelKey)
  await h.built.scheduler.tick()
  const result = await poll(h)
  if (!result?.job) throw new Error(`no job handed to worker: ${JSON.stringify(result)}`)
  return (result.job as { jobId: string }).jobId
}

export async function completeJob(h: Harness, id: string, text = 'hello'): Promise<void> {
  const bytes = Buffer.from(text)
  const sha = createHash('sha256').update(bytes).digest('hex')
  const upload = await h.built.app.inject({
    method: 'PUT',
    url: `/internal/jobs/${id}/artifacts/out.txt`,
    headers: {
      'x-worker-token': h.workerToken,
      'x-worker-id': WORKER_ID,
      'x-artifact-mime': 'text/plain',
      'content-type': 'application/octet-stream',
    },
    payload: bytes,
  })
  if (upload.statusCode !== 200) throw new Error(`upload failed: ${upload.body}`)
  const done = await h.built.app.inject({
    method: 'POST',
    url: `/internal/jobs/${id}/complete`,
    headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
    payload: { artifacts: [{ name: 'out.txt', mime: 'text/plain', bytes: bytes.length, sha256: sha }] },
  })
  if (done.statusCode !== 200) throw new Error(`complete failed: ${done.body}`)
}
